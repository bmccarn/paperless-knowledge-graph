/** Run from the checkout root after npm --prefix frontend test. No network or user data. */
const assert = require("node:assert/strict");
const build = process.cwd() + "/frontend/.test-build/";
const { neighborhoodLayout, placeNeighbors } = require(build + "graph-layout.js");
const { filterLayout, showMoreFiltered } = require(build + "graph-filters.js");
const { linksByFamily } = require(build + "graph-inspector.js");
const { timelineTracks } = require(build + "graph-timeline.js");
const { placeLabels, labelCandidates } = require(build + "graph-encoding.js");

function measure(run, samples = 21) {
  for (let i = 0; i < 3; i++) run();
  const times = Array.from({ length: samples }, () => {
    const start = performance.now();
    run();
    return performance.now() - start;
  }).sort((a, b) => a - b);
  return { samples, median_ms: Number(times[Math.floor(samples / 2)].toFixed(3)) };
}

const documents = Object.fromEntries(Array.from({ length: 1000 }, (_, i) => [i + 1, {
  date: `${1980 + Math.floor(i / 12)}-${String(i % 12 + 1).padStart(2, "0")}-01`,
  title: "Synthetic",
}]));
const links = Array.from({ length: 2000 }, (_, i) => ({
  key: `f~EMPLOYS~n${i}`, neighbor: { id: "n" + i, label: "Person", name: "Example " + i },
  family: "parties", direction: "out", type: "EMPLOYS", support_state: "supported",
  records: Array.from({ length: 5 }, (_, j) => ({ doc_id: 1 + (i * 91 + j) % 1000, inferred: false, confidence: 0.94 })),
}));
const raw = { focus: { id: "f", label: "Organization", name: "Synthetic", is_hub: true }, links, documents, owner_duplicates: [] };
const placed = () => placeNeighbors(raw);
const ranked = () => linksByFamily(raw);
const ids = new Set(placed().get("parties").slice(120, 145).map(member => member.id));
const filtered = { ...raw, links: links.filter(link => ids.has(link.neighbor.id)) };
const expand = () => showMoreFiltered(raw, filtered, 2, {}, "parties");
const points = Array.from({ length: 150 }, (_, i) => [Math.cos(i), Math.sin(i)]);
const labels = points.map(([x, y]) => ({
  candidates: labelCandidates(300 * x, 300 * y, 12, 110, [x, y]), rule: "optional",
}));
const obstacles = points.map(([x, y]) => ({ x0: 300 * x - 12, x1: 300 * x + 12, y0: 300 * y - 12, y1: 300 * y + 12 }));
const layout = () => placeLabels(labels, obstacles);
const monthly = [{ ...links[0], records: Object.keys(documents).map(id => ({ doc_id: Number(id), inferred: false })) }];
const tracks = () => timelineTracks(monthly, documents, 24);

assert.equal(ranked()[0].links.length, 2000);
assert.equal(placed().get("parties").length, 2000);
assert.equal(filterLayout(neighborhoodLayout(raw, 2, expand()), filtered).sectors[0].drawn, 25);
assert.equal(tracks().tracks[0].marks.length, 1000);
assert.equal(layout().length, 150);
console.log(JSON.stringify({
  rank: measure(ranked), place: measure(placed), expand: measure(expand, 11),
  labels: measure(layout, 51), monthly: measure(tracks),
}, null, 2));
