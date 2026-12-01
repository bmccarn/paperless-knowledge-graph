import { test } from "node:test";
import assert from "node:assert/strict";
import { accountMatches, addMentions, arrangeOverview, BRIDGES, bridgeLinks, densityLinks, drawnPair, parseDensity, drawnRelationships, familyLabel, GROUP_MIN, lineNear, mentionNear, nameBox, overviewLinks, packCircles, parseMention, propagateLabels, relatedLinks, relationshipParams } from "../.test-build/graph-overview.js";
import { FAMILIES } from "../.test-build/graph-layout.js";

const ALL = ["parties", "money", "coverage", "health", "service", "places", "time", "doclinks", "loose", "other"];
const filters = (change = {}) => ({ families: ALL, support: "all", minDocs: 1, owner: null, ...change });

/** A synthetic response: ids in index order, a hub star, a chain, a pair, an owner and its only-linked entity. */
function response() {
  const nodes = [];
  const links = [];
  const node = (label, name, documents = 1, count = 1) => nodes.push([`n-${String(nodes.length).padStart(3, "0")}`, label, name, documents, count]) - 1;
  const owner = node("Person", "Owner", 90, 40);
  const hub = node("Organization", "Harbor Mutual", 33, 34);
  // 33 copies of one address around one organization, as near-duplicates are in a real archive.
  for (let k = 0; k < 33; k++) links.push([hub, node("Address", k % 3 ? "2 Harbor Way" : "", 1, 1), 1, 0, 1 << 5]);
  const chain = [node("Person", "Avery Brooks", 4, 3), node("Contract", "Lease", 6, 2), node("FinancialItem", "Rent", 6, 2), node("Event", "Move", 2, 1)];
  for (let k = 1; k < chain.length; k++) links.push([chain[k - 1], chain[k], 2, k === 2 ? 2 : 0, 1 << 1]);
  const pair = [node("Product", "Car", 3, 1), node("Contract", "Loan", 2, 1)];
  links.push([pair[0], pair[1], 3, 1, 1 << 0]);
  const lonely = node("Organization", "Library", 1, 1);
  links.push([owner, lonely, 4, 0, 1 << 4], [owner, hub, 9, 0, 1 << 0]);
  // The route sorts pairs by index.
  links.forEach(link => { if (link[0] > link[1]) [link[0], link[1]] = [link[1], link[0]]; });
  links.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  return { version: "v1", columns: ["id", "label", "name", "evidence_doc_count", "link_count"], nodes,
    link_columns: ["source", "target", "weight", "support", "families"], links, owner, unlinked: 12, truncated: false };
}

test("the same response yields the same groups and positions", () => {
  const first = arrangeOverview(response(), filters());
  const second = arrangeOverview(structuredClone(response()), filters());
  assert.deepEqual(second.groups, first.groups);
  assert.deepEqual([...second.positions], [...first.positions]);
  assert.deepEqual(second.small, first.small);
});

test("the map includes the owner by default", () => {
  const map = arrangeOverview(response(), filters());
  assert.equal(map.ownerOnly, 0);
  assert.ok(!Number.isNaN(map.positions[0]) && !Number.isNaN(map.positions[2 * 41]), "the owner and its only neighbor are drawn");
  assert.deepEqual(arrangeOverview(response(), filters({ owner: "show" })).positions, map.positions);
});

test("groups have at least four entities, are named after their lead, and hiding the owner leaves it out", () => {
  const map = arrangeOverview(response(), filters({ owner: "hide" }));
  assert.deepEqual(map.groups.map(group => [map.nodes[group.lead].name, group.members.length, group.links]), [["Harbor Mutual", 34, 33], ["Lease", 4, 3]]);
  // The lead has the most evidence documents; Lease and Rent tie on 6 and 2 links, so the smaller id leads.
  assert.equal(map.groups[1].id, map.nodes[map.groups[1].lead].id);
  assert.deepEqual(map.groups[1].members.map(node => map.nodes[node].name), ["Lease", "Rent", "Avery Brooks", "Move"]);
  assert.deepEqual(map.groups[0].kinds, [{ label: "Address", count: 33 }, { label: "Organization", count: 1 }]);
  assert.deepEqual(map.small.map(set => set.map(node => map.nodes[node].name)), [["Car", "Loan"]]);
  assert.equal(map.ownerOnly, 1);
  assert.ok(Number.isNaN(map.positions[0]) && Number.isNaN(map.positions[2 * 41]), "neither the owner nor its only neighbor is drawn");
  assert.ok(map.groups.every(group => group.members.length >= GROUP_MIN));
});

test("group circles never touch and every member sits inside its circle", () => {
  const map = arrangeOverview(response(), filters());
  const [a, b] = map.groups;
  assert.ok(Math.hypot(a.x - b.x, a.y - b.y) >= a.r + b.r);
  for (const group of map.groups) for (const node of group.members)
    assert.ok(Math.hypot(map.positions[node * 2] - group.x, map.positions[node * 2 + 1] - group.y) <= group.r);
  const radii = [80, 60, 60, 40, 30, 30, 20, 12, 12, 12];
  const centers = packCircles(radii);
  for (let i = 0; i < radii.length; i++) for (let j = i + 1; j < radii.length; j++)
    assert.ok(Math.hypot(centers[i].x - centers[j].x, centers[i].y - centers[j].y) >= radii[i] + radii[j]);
  assert.deepEqual(centers[0], { x: 0, y: 0 });
  // Groups come in entity order: a chain of 17 has a smaller circle than stars of 14. The largest circle still goes first.
  const mixed = [40, 60, 60, 60, 12, 80];
  const spread = packCircles(mixed);
  for (let i = 0; i < mixed.length; i++) for (let j = i + 1; j < mixed.length; j++)
    assert.ok(Math.hypot(spread[i].x - spread[j].x, spread[i].y - spread[j].y) >= mixed[i] + mixed[j], `circles ${i} and ${j} overlap`);
  assert.deepEqual(spread[5], { x: 0, y: 0 });
});

test("label propagation settles a star on one label and visits nodes in id order", () => {
  // Leaves 1 to 4 around hub 0: the hub takes the smallest leaf label on a tie, and the leaves follow it.
  const star = propagateLabels(5, [1, 2, 3, 4].map(leaf => ({ source: 0, target: leaf })));
  assert.equal(new Set(star).size, 1);
  // Two separate triangles stay two groups. (One bridge would merge them: ties go to the smaller label.)
  const triangles = propagateLabels(6, [[0, 1], [1, 2], [0, 2], [3, 4], [4, 5], [3, 5]].map(([source, target]) => ({ source, target })));
  assert.deepEqual([...triangles], [1, 1, 1, 4, 4, 4]);
  assert.deepEqual([...propagateLabels(3, [])], [0, 1, 2]);
});

test("two neighbors of a hub that link to each other stay in the hub's group", () => {
  // Hub 5 has the most documents; leaves 0 and 1 also link to each other. Started from their index, the two leaves tie
  // and keep their own smaller label; started from the lead rank, the tie goes to the hub.
  const links = [[0, 5], [1, 5], [2, 5], [3, 5], [4, 5], [0, 1]].map(([source, target]) => ({ source, target }));
  assert.notEqual(new Set(propagateLabels(6, links)).size, 1);
  assert.equal(new Set(propagateLabels(6, links, Int32Array.from([1, 2, 3, 4, 5, 0]))).size, 1);
  const nodes = [0, 1, 2, 3, 4, 5].map(index => [`n-${index}`, "Address", `Copy ${index}`, index === 5 ? 30 : 1, 1]);
  const map = arrangeOverview({ ...response(), nodes, links: links.map(({ source, target }) => [source, target, 1, 0, 1]), owner: null }, filters());
  assert.deepEqual(map.groups.map(group => group.members.length), [6]);
});

test("the family filter hides a pair only when none of its families is shown", () => {
  const links = [{ source: 1, target: 2, weight: 3, support: 0, families: 0b11 }, { source: 2, target: 3, weight: 1, support: 2, families: 0b100 },
    { source: 0, target: 3, weight: 0, support: 0, families: 1 }, { source: 4, target: 5, weight: 0, support: 0, families: 1 }];
  const keys = list => list.map(link => `${link.source}-${link.target}`);
  assert.deepEqual(keys(overviewLinks(links, 0, filters())), ["1-2", "2-3", "0-3", "4-5"], "the owner's pairs stay by default");
  assert.deepEqual(keys(overviewLinks(links, 0, filters({ owner: "hide" }))), ["1-2", "2-3", "4-5"], "hidden, the owner's pairs go; a pair without records stays");
  assert.deepEqual(keys(overviewLinks(links, 0, filters({ families: ["money"] }))), ["1-2"]);
  assert.deepEqual(overviewLinks(links, 0, filters({ families: ["money"] })).map(link => link.families), [0b10], "a pair keeps only its shown families");
  assert.deepEqual(keys(overviewLinks(links, 0, filters({ support: "supported" }))), ["1-2", "0-3", "4-5"]);
  assert.deepEqual(keys(overviewLinks(links, 0, filters({ support: "inferred" }))), ["2-3"]);
  assert.deepEqual(keys(overviewLinks(links, 0, filters({ minDocs: 2 }))), ["1-2"]);
});

test("filters regroup the map and count what they hide", () => {
  const map = arrangeOverview(response(), filters({ families: ["money", "parties"], owner: "hide" }));
  assert.deepEqual(map.groups.map(group => group.members.length), [4]);
  assert.equal(map.hidden, 34);
});

test("a link to a node outside the response is an arranging error", () => {
  const broken = { ...response(), links: [[0, 99, 1, 0, 1]] };
  assert.throws(() => arrangeOverview(broken, filters()), /outside the 42 nodes/);
});

test("an archive with no entity links arranges to nothing", () => {
  const empty = arrangeOverview({ ...response(), nodes: [], links: [], owner: null }, filters());
  assert.deepEqual([empty.groups.length, empty.small.length, empty.band], [0, 0, null]);
});

test("a name box touches no other circle or name box", () => {
  const radii = [90, 70, 60, 50, 40, 30, 30, 20, 20, 12, 12, 12];
  const names = radii.map((_, index) => (index < 6 ? { w: 220, h: 30 } : null));
  const gap = 10;
  const centers = packCircles(radii, gap, names, 1.7);
  const boxes = names.map((name, index) => name && nameBox(centers[index].x, centers[index].y, radii[index], name));
  const reach = (x, y, box) => Math.hypot(Math.max(box.x0 - x, 0, x - box.x1), Math.max(box.y0 - y, 0, y - box.y1));
  for (let i = 0; i < radii.length; i++) for (let j = 0; j < radii.length; j++) {
    if (i === j) continue;
    assert.ok(Math.hypot(centers[i].x - centers[j].x, centers[i].y - centers[j].y) >= radii[i] + radii[j] + gap, `circles ${i} and ${j}`);
    if (boxes[i]) assert.ok(reach(centers[j].x, centers[j].y, boxes[i]) >= radii[j] + gap, `name ${i} and circle ${j}`);
    if (boxes[i] && boxes[j]) assert.ok(boxes[i].x1 <= boxes[j].x0 || boxes[j].x1 <= boxes[i].x0 || boxes[i].y1 <= boxes[j].y0 || boxes[j].y1 <= boxes[i].y0, `names ${i} and ${j}`);
  }
});

test("the small groups band sits above the map, with room for its caption inside the bounds", () => {
  const map = arrangeOverview(response(), filters());
  assert.ok(map.band.y1 < Math.min(...map.groups.map(group => group.y - group.r)), "the band ends above every group");
  assert.ok(map.bounds.y0 < map.band.y0, "the caption's line is inside the bounds");
  assert.ok(map.scale > 0 && map.scale <= 2);
});

test("map zoom draws the strongest links between groups, and every link of a selected group", () => {
  // Groups 0 to 3 and the band (-1). Pairs: 0-1 weight 5 in two links, 1-2 weight 5 in two links, 0-2 weight 4, 2-3 weight 1.
  const groupOf = Int32Array.from([0, 0, 1, 1, 2, 2, 3, -1, -1]);
  const link = (source, target, weight) => ({ source, target, weight, support: 0, families: 1 });
  const links = [link(0, 1, 9), link(0, 2, 2), link(1, 3, 3), link(0, 4, 4), link(2, 5, 4), link(4, 6, 1), link(0, 7, 6), link(7, 8, 1), link(5, 3, 1)];
  // Inside a group (0) and inside the band (7) never count; the band link (6) shows only for a selected group.
  assert.deepEqual(bridgeLinks(links, groupOf, null, 2), [2, 4], "0-1 and 1-2 tie on weight and count, ahead of 0-2");
  assert.deepEqual(bridgeLinks(links, groupOf, null, 1), [2], "the pair 0-1 is drawn as its heaviest link");
  assert.deepEqual(bridgeLinks(links, groupOf, null), [2, 3, 4, 5]);
  assert.deepEqual(bridgeLinks(links, groupOf, 0, 0), [1, 2, 3, 6], "a selected group shows all of its links to other groups and the band");
  assert.deepEqual(bridgeLinks(links, groupOf, 3, 1), [2, 5]);
  assert.equal(BRIDGES, 16);
});

test("a click within 5 screen pixels of a drawn line selects it, the nearest first", () => {
  const map = { positions: Float64Array.from([0, 0, 100, 0, 0, 10, NaN, NaN]), groupOf: Int32Array.from([0, 0, 1, -1]),
    links: [{ source: 0, target: 1 }, { source: 0, target: 2 }, { source: 1, target: 3 }] };
  assert.equal(lineNear(map, new Set(), 50, 4, 1), map.links[0]);
  assert.equal(lineNear(map, new Set(), 50, 6, 1), null, "more than 5 px away");
  assert.equal(lineNear(map, new Set(), 50, 2, 0.5), map.links[0], "4 graph units are 2 px at half zoom");
  assert.equal(lineNear(map, new Set(), 0, 10, 0.5), null, "a line between groups is drawn only when the density keeps it");
  assert.equal(lineNear(map, new Set([1]), 0, 10, 0.5), map.links[1]);
  assert.equal(lineNear(map, new Set(), 0, 10, 2), null, "detail zoom follows the same density");
});

test("a density draws the strongest pairs of groups, and Full draws every line between groups", () => {
  const groupOf = Int32Array.from([0, 0, 1, 1, 2, 2, 3, -1, -1]);
  const link = (source, target, weight) => ({ source, target, weight, support: 0, families: 1 });
  const links = [link(0, 1, 9), link(0, 2, 2), link(1, 3, 3), link(0, 4, 4), link(2, 5, 4), link(4, 6, 1), link(0, 7, 6), link(7, 8, 1), link(5, 3, 1)];
  assert.deepEqual([...densityLinks(links, groupOf, "low")], bridgeLinks(links, groupOf));
  assert.deepEqual([...densityLinks(links, groupOf, "full")].sort((p, q) => p - q), [1, 2, 3, 4, 5, 6, 8], "every link whose ends are in different groups or the band");
  assert.deepEqual([...densityLinks(links, groupOf, "full", 0)].sort((p, q) => p - q), [1, 2, 3, 4, 5, 6, 8]);
  assert.equal(parseDensity("high"), "high");
  assert.equal(parseDensity(null), "low");
  assert.equal(parseDensity("everything"), "low");
});

test("matches are represented by drawn lines, both directions and every type of a pair; the rest are omitted", () => {
  // Groups 0 (a, b) and 1 (c, d); e is in the band. Lines: a-b inside group 0, b-c and a-d between the groups, c-e to the band.
  const nodes = ["a", "b", "c", "d", "e"].map(id => ({ id, label: "Person", name: id, documents: 1, links: 1 }));
  const groupOf = Int32Array.from([0, 0, 1, 1, -1]);
  const line = (source, target) => ({ source, target, weight: 1, support: 0, families: 1 });
  const map = { nodes, groupOf, links: [line(0, 1), line(1, 2), line(0, 3), line(2, 4)] };
  const rel = (source, type, target) => ({ key: `${source}~${type}~${target}`, source, target });
  const matches = [rel("a", "KNOWS", "b"), rel("b", "EMPLOYS", "a"), rel("a", "PAYS", "b"), rel("c", "KNOWS", "b"), rel("a", "KNOWS", "d"),
    rel("c", "KNOWS", "e"), rel("a", "KNOWS", "c"), rel("a", "KNOWS", "off-map"), rel("x", "KNOWS", "y")];
  // Only the line b-c is kept between groups: a-d, c-e, the pair a-c without a line and both off-map ends are omitted.
  const low = accountMatches(map, new Set([1]), matches);
  assert.equal(low.represented, 4);
  assert.deepEqual(low.omitted.map(item => item.key), ["a~KNOWS~d", "c~KNOWS~e", "a~KNOWS~c", "a~KNOWS~off-map", "x~KNOWS~y"]);
  assert.deepEqual([...low.members], [[0, 3], [1, 1]], "the line a-b stands for three relationships in two directions");
  const full = accountMatches(map, new Set([1, 2, 3]), matches);
  assert.equal(full.represented + full.omitted.length, matches.length);
  assert.deepEqual(full.omitted.map(item => item.key), ["a~KNOWS~c", "a~KNOWS~off-map", "x~KNOWS~y"], "Full still omits pairs without a line");
});

test("relationship queries carry only the filters that differ from the defaults", () => {
  assert.deepEqual(relationshipParams(filters()), { owner: "show" });
  assert.deepEqual(relationshipParams(filters({ owner: "hide", support: "inferred", minDocs: 3, families: ["money"] })),
    { owner: "hide", families: "money", support: "inferred", min_docs: "3" });
});

test("a selection relates the links of its group, its entity or its pair; nothing fades without one", () => {
  const groupOf = Int32Array.from([0, 0, 1, 1, -1]);
  const link = (source, target) => ({ source, target, weight: 1, support: 0, families: 1 });
  const links = [link(0, 1), link(1, 2), link(2, 3), link(3, 4), link(0, 3)];
  assert.equal(relatedLinks(links, groupOf, null), null);
  assert.deepEqual([...relatedLinks(links, groupOf, { group: 0 })], [0, 1, 4], "inside the group and out of it");
  assert.deepEqual([...relatedLinks(links, groupOf, { node: 3 })], [2, 3, 4]);
  assert.deepEqual([...relatedLinks(links, groupOf, { pair: [3, 0] })], [4], "a pair in either order");
  assert.deepEqual([...relatedLinks(links, groupOf, { node: 9 })], [], "an entity without links relates none");
});

test("a pair is labelled by its first family, with a count of the others", () => {
  assert.equal(familyLabel(1 << 1, FAMILIES), "Money and accounts");
  assert.equal(familyLabel((1 << 0) | (1 << 2) | (1 << 9), FAMILIES), "Parties and roles +2");
  assert.equal(familyLabel(0, FAMILIES), "");
});

test("the inspector lists the relationships behind the drawn lines: the pair decides, by its shown families", () => {
  const nodes = ["a", "b", "c", "owner"].map(id => ({ id }));
  // a-b is drawn for parties and money (a filter hid its coverage); a-c is not drawn; a-owner never is.
  const map = { nodes, links: [{ source: 0, target: 1, weight: 2, support: 1, families: 0b11 }] };
  const row = (family, neighbor, key) => ({ key, family, neighbor: { id: neighbor } });
  const rows = [row("parties", "b", "1"), row("money", "b", "2"), row("coverage", "b", "3"), row("parties", "c", "4"), row("parties", "owner", "5")];
  assert.deepEqual(drawnRelationships(rows, 0, map).map(link => link.key), ["1", "2"], "two relationships between the same entities, both listed");
  assert.deepEqual(drawnRelationships(rows, 1, map), [], "seen from b, a's rows name a, not b");
  assert.deepEqual(drawnRelationships([row("unmapped", "b", "6")], 0, { nodes, links: [{ ...map.links[0], families: 1 << 9 }] }).map(link => link.key), ["6"], "an unknown family counts as other");
});

test("a selected pair highlights only a line the map draws", () => {
  const links = [{ source: 0, target: 1 }, { source: 2, target: 1 }];
  assert.deepEqual(drawnPair(links, 1, 0), [1, 0], "either order");
  assert.equal(drawnPair(links, 0, 2), null, "both ends drawn, no line between them");
  assert.equal(drawnPair(links, 0, -1), null, "an end not on the map");
});

test("the mentions layer adds one document and two mentions without moving the map", () => {
  const map = arrangeOverview(response(), filters());
  const before = Float64Array.from(map.positions);
  const [a, c] = [map.nodes[1].id, map.nodes[36].id];
  const names = { only: { label: "Organization", name: "Mentioned only" } };
  const layered = addMentions(map, [{ doc_id: 9001, entity: a }, { doc_id: 9001, entity: c }, { doc_id: 9002, entity: a }, { doc_id: 9003, entity: "only" }], names);
  assert.deepEqual([...layered.positions.slice(0, before.length)], [...before]);
  assert.deepEqual(layered.groups, map.groups);
  assert.equal(layered.links, map.links);
  const at = id => layered.nodes.findIndex(node => node.id === id);
  assert.deepEqual(layered.nodes.slice(layered.layer.start).map(node => node.id), ["doc:9001", "doc:9002", "doc:9003", "only"]);
  assert.deepEqual([...layered.layer.mentions], [at("doc:9001"), 1, at("doc:9001"), 36, at("doc:9002"), 1, at("doc:9003"), at("only")]);
  assert.equal(layered.nodes[at("doc:9001")].links, 2);
  // Every layer node is placed, and none sits on another node.
  const points = new Set();
  for (let node = 0; node < layered.nodes.length; node++) {
    if (Number.isNaN(layered.positions[node * 2])) continue;
    points.add(`${layered.positions[node * 2].toFixed(3)},${layered.positions[node * 2 + 1].toFixed(3)}`);
  }
  assert.equal(points.size, [...layered.positions].filter((_, index) => index % 2 === 0).filter(value => !Number.isNaN(value)).length);
  assert.ok(layered.nodes.slice(layered.layer.start).every((_, offset) => !Number.isNaN(layered.positions[(layered.layer.start + offset) * 2])));
  // The entity reached only by a mention keeps its name and counts its document.
  assert.deepEqual(layered.nodes[at("only")], { id: "only", label: "Organization", name: "Mentioned only", documents: 1, links: 0 });
  assert.equal(addMentions(map, [], {}), map);
  assert.ok(layered.bounds.y1 >= map.bounds.y1);
  assert.deepEqual(parseMention("men:9001~abc"), { doc: "doc:9001", entity: "abc" });
  assert.equal(parseMention("doc:9001"), null);
});

test("a mention line is picked within 5 screen pixels", () => {
  const map = arrangeOverview(response(), filters());
  const layered = addMentions(map, [{ doc_id: 9001, entity: map.nodes[1].id }], {});
  const [d, e] = [layered.layer.mentions[0], layered.layer.mentions[1]];
  const x = (layered.positions[d * 2] + layered.positions[e * 2]) / 2, y = (layered.positions[d * 2 + 1] + layered.positions[e * 2 + 1]) / 2;
  assert.equal(mentionNear(layered, x, y, 1), 0);
  assert.equal(mentionNear(layered, x + 50, y + 50, 1), null);
  assert.equal(mentionNear(map, x, y, 1), null);
});
