/**
 * Overview's Document mentions layer: off by default, a shared document between two entities, positions and camera
 * through hide and show, a removed mention, separate counts and the owner filter, source states, a pending load, and the
 * desktop gate with 3,000 relationships and 12,000 mentions from the synthetic service.
 */
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
import { runGate } from './overview-gate.mjs';
const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ['localhost', '127.0.0.1'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-overview-mentions-ui');
await mkdir(artifacts, { recursive: true });

// The synthetic service's Overview; A and C are drawn entities in two different groups that no relationship joins.
const overview = await (await fetch(`${base}/api/graph/overview`)).json();
const relationships = (await (await fetch(`${base}/api/graph/relationships?limit=1000`)).json()).relationships;
const joined = new Set(relationships.flatMap(item => [`${item.source}|${item.target}`, `${item.target}|${item.source}`]));
const ids = overview.nodes.map(row => row[0]);
const owner = ids[overview.owner];
const A = ids.find(id => id !== owner && relationships.some(item => item.source === id || item.target === id));
const C = ids.find(id => id !== owner && id !== A && !joined.has(`${A}|${id}`) && relationships.some(item => item.source === id || item.target === id));
const ONLY = 'mentions-only-entity';
const name = id => overview.nodes.find(row => row[0] === id)?.[2];
// 7001 mentions A and C; 7002 only an entity no relationship joins; 7003 (denied), 7004 (missing) and 7005 (unavailable)
// mention A or C; 7006 mentions the owner.
const MENTIONS = [[7001, A], [7001, C], [7002, ONLY], [7003, A], [7004, C], [7005, C], [7006, owner]]
  .map(([doc, entity]) => ({ key: `${doc}~${entity}`, doc_id: doc, entity })).sort((p, q) => (p.key < q.key ? -1 : 1));
const NAMES = { [ONLY]: { label: 'Organization', name: 'Quarry Lane Clinic' } };
for (const id of [A, C, owner]) NAMES[id] = { label: overview.nodes.find(row => row[0] === id)[1], name: name(id) };
function mentionPage(url) {
  const rows = MENTIONS.filter(item => !(url.searchParams.get('owner') === 'hide' && item.entity === owner));
  return { version: 'mentions-1', total: rows.length, mentions: rows, next: null, owner, nodes: Object.fromEntries(rows.map(item => [item.entity, NAMES[item.entity]])) };
}

const browser = await chromium.launch();
const errors = [];
try {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 });
  const p = await context.newPage();
  p.setDefaultTimeout(20000);
  p.on('pageerror', error => errors.push(error.message));
  // The canvas records the text and stroked segments of its latest frame, in page pixels.
  await p.addInitScript(() => {
    const frame = window.__overviewFrame = { texts: [], segments: [] };
    const { clearRect, fillText, stroke } = CanvasRenderingContext2D.prototype;
    const { moveTo, lineTo } = Path2D.prototype;
    Path2D.prototype.moveTo = function (x, y) { (this.ops ??= []).push([x, y]); return moveTo.call(this, x, y); };
    Path2D.prototype.lineTo = function (x, y) { (this.ops ??= []).push([x, y, true]); return lineTo.call(this, x, y); };
    CanvasRenderingContext2D.prototype.clearRect = function (...args) {
      if (this.canvas.isConnected) { frame.texts = []; frame.segments = []; }
      return clearRect.apply(this, args);
    };
    CanvasRenderingContext2D.prototype.fillText = function (text, x, y, ...rest) {
      const at = new DOMPoint(x, y).matrixTransform(this.getTransform());
      frame.texts.push({ text, size: Math.round(Number(/(\d+)px/.exec(this.font)[1]) * this.getTransform().a), x: at.x, y: at.y });
      return fillText.call(this, text, x, y, ...rest);
    };
    CanvasRenderingContext2D.prototype.stroke = function (path, ...rest) {
      if (this.canvas.isConnected && path instanceof Path2D && path.ops) {
        const matrix = this.getTransform();
        const point = ([x, y]) => { const q = new DOMPoint(x, y).matrixTransform(matrix); return [q.x, q.y]; };
        path.ops.forEach((op, index) => { if (op[2] && index) frame.segments.push([point(path.ops[index - 1]), point(op)]); });
      }
      return path === undefined ? stroke.call(this) : stroke.call(this, path, ...rest);
    };
  });
  const caption = () => p.getByRole('status').filter({ hasText: /^Map of the archive:/ }).textContent();
  const frame = () => p.evaluate(() => structuredClone(window.__overviewFrame));
  const camera = () => p.evaluate(() => { const z = [...document.querySelectorAll('canvas')].find(c => c.width > 600).__zoom; return [z.k, z.x, z.y]; });
  const settle = () => p.waitForTimeout(700);
  const requests = [];
  let hold = null;
  await p.route('**/api/graph/mentions?*', async route => {
    const url = new URL(route.request().url());
    requests.push(url);
    if (hold) await hold;
    await route.fulfill({ json: mentionPage(url) }).catch(() => {});
  });
  const SOURCES = { 7003: { state: 'denied' }, 7004: { state: 'missing' } };
  await p.route('**/api/graph/document-source/*', route => {
    const doc = Number(route.request().url().split('/').at(-1));
    if (doc === 7005) return route.fulfill({ status: 503, json: { detail: 'source_unavailable' } });
    return route.fulfill({ json: { doc_id: doc, ...(SOURCES[doc] ?? { state: 'available', title: `Synthetic source ${doc}`, created: '2026-09-01' }) } });
  });
  const open = async (query = '') => {
    await p.goto(`${base}/graph?view=overview${query}`);
    await p.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
    await p.waitForFunction(() => window.__overviewFrame.texts.some(text => text.size === 15));
    await settle();
  };
  const toggle = p.getByRole('button', { name: 'Document mentions', exact: true });
  const names = shot => shot.texts.filter(text => text.size === 15).map(text => [text.text, Math.round(text.x), Math.round(text.y)]);
  const sameNames = (before, after) => {
    assert.ok(names(before).length >= 3);
    for (const [text, x, y] of names(before)) {
      const moved = names(after).find(([other]) => other === text);
      assert.ok(moved && Math.abs(moved[1] - x) <= 1 && Math.abs(moved[2] - y) <= 1, `${text} stays at ${x}, ${y}`);
    }
  };
  const relationshipTotal = async () => /([\d,]+) relationships match the filters/.exec(await caption())[1];

  // 1. The layer starts off: no mention request, no mention count. Turning it on adds the documents and their mentions
  // in place: group names, camera and the relationship total stay; the segments grow by exactly the 6 mentions.
  await open(`&sel=${A}`);
  assert.equal(await toggle.getAttribute('aria-pressed'), 'false');
  assert.equal(requests.length, 0, 'no mention request while the layer is off');
  assert.doesNotMatch(await caption(), /document mention/);
  const total = await relationshipTotal();
  const before = await frame(), view = await camera();
  await toggle.click();
  await p.waitForURL(/layer=mentions/);
  await p.getByRole('status').filter({ hasText: '7 document mentions match the owner filter. All 7 drawn, in 6 documents.' }).waitFor();
  await settle();
  const on = await frame();
  sameNames(before, on);
  assert.deepEqual(await camera(), view, 'the camera does not move');
  assert.equal(on.segments.length - before.segments.length, 7, 'one line per mention');
  assert.equal(await relationshipTotal(), total, 'mentions leave the relationship total unchanged');
  assert.equal(new URL(p.url()).searchParams.get('sel'), A, 'the selection survives');
  await p.screenshot({ path: path.join(artifacts, 'mentions-on.png') });

  // 2. A to C through the shared document, without leaving the map.
  const entity = p.getByRole('region', { name: 'Inspector: entity' });
  await entity.getByRole('list', { name: /^Documents that mention / }).getByRole('button', { name: /Document 7001/ }).click();
  const document = p.getByRole('region', { name: 'Inspector: document' });
  await document.getByRole('heading', { name: 'Synthetic source 7001' }).waitFor();
  assert.equal(new URL(p.url()).searchParams.get('sel'), 'doc:7001');
  const mentioned = document.getByRole('list', { name: 'Entities this document mentions' }).getByRole('button');
  assert.equal(await mentioned.count(), 2, 'one document, two mentions');
  await mentioned.filter({ hasText: name(C) }).click();
  await p.waitForURL(url => url.searchParams.get('sel') === C);
  await entity.getByRole('heading', { name: name(C) }).waitFor();
  assert.equal(new URL(p.url()).searchParams.get('view'), 'overview');
  await document.getByRole('link', { name: 'Open document' }).waitFor({ state: 'detached' });

  // 3. An entity linked only to documents becomes reachable through its document.
  await p.goto(`${base}/graph?view=overview&layer=mentions&sel=doc:7002`);
  await document.getByRole('list', { name: 'Entities this document mentions' }).getByRole('button', { name: /Quarry Lane Clinic/ }).click();
  await entity.getByRole('heading', { name: 'Quarry Lane Clinic' }).waitFor();
  await entity.getByText('Placed beside a document that mentions it.').waitFor();
  // Hiding the layer takes that entity off the map, and a notice says so in place of its inspector.
  await toggle.click();
  await p.waitForURL(url => !url.searchParams.has('layer') && !url.searchParams.has('sel'));
  await p.getByRole('status').filter({ hasText: 'Document mentions are hidden, so Quarry Lane Clinic, which only documents place on the map, is no longer shown.' }).waitFor();

  // 4. Source states: a denied or missing source shows no title and no links; a failed request offers Retry.
  for (const [doc, text] of [[7003, 'Paperless refused access to this document'], [7004, 'it is missing, or not visible to the archive'], [7005, 'The source details did not load.']]) {
    await p.goto(`${base}/graph?view=overview&layer=mentions&sel=doc:${doc}`);
    await document.getByText(text, { exact: false }).waitFor();
    assert.equal(await document.getByRole('heading', { level: 2 }).textContent(), `Document ${doc}`);
    assert.equal(await document.getByRole('link').count(), 0, `document ${doc} offers no document link`);
    assert.doesNotMatch(await document.textContent(), /Synthetic source/);
  }
  await document.getByRole('button', { name: 'Retry' }).waitFor();

  // Paperless link: offered once the archive's Paperless address is known, hidden while the configuration fails; the in-app link stays.
  await p.goto(`${base}/graph?view=overview&layer=mentions&sel=doc:7001`);
  await document.getByRole('link', { name: 'Open in Paperless' }).waitFor();
  await p.route('**/api/config', route => route.fulfill({ status: 500, json: { detail: 'Synthetic config failure' } }));
  await p.goto(`${base}/graph?view=overview&layer=mentions&sel=doc:7001`);
  await document.getByRole('link', { name: 'Open document' }).waitFor();
  await p.waitForLoadState('networkidle');
  assert.equal(await document.getByRole('link', { name: 'Open in Paperless' }).count(), 0);
  await p.unroute('**/api/config');

  // 5. Hide and show at a fixed camera keep names, camera and the entity selection; a selected mention moves to its entity.
  await open(`&layer=mentions&sel=${A}`);
  await p.getByRole('status').filter({ hasText: 'All 7 drawn' }).waitFor();
  await settle();
  const shown = await frame(), shownView = await camera();
  await toggle.click();
  await p.waitForURL(url => !url.searchParams.has('layer'));
  await settle();
  const hidden = await frame();
  sameNames(shown, hidden);
  assert.deepEqual(await camera(), shownView);
  assert.equal(shown.segments.length - hidden.segments.length, 7);
  assert.equal(new URL(p.url()).searchParams.get('sel'), A);
  await toggle.click();
  await p.getByRole('status').filter({ hasText: 'All 7 drawn' }).waitFor();
  await settle();
  sameNames(shown, await frame());
  assert.deepEqual(await camera(), shownView);
  await p.goto(`${base}/graph?view=overview&layer=mentions&sel=${encodeURIComponent(`men:7001~${C}`)}`);
  const mention = p.getByRole('region', { name: 'Inspector: mention' });
  await mention.getByRole('heading', { name: 'Synthetic source 7001' }).waitFor();
  await toggle.click();
  await p.waitForURL(url => url.searchParams.get('sel') === C && !url.searchParams.has('layer'));
  await p.getByRole('status').filter({ hasText: 'Document mentions are hidden, so the selection moved from the mention to this entity.' }).waitFor();
  await entity.getByRole('heading', { name: name(C) }).waitFor();
  // Showing the layer again keeps the entity and drops the notice.
  await toggle.click();
  await p.waitForURL(/layer=mentions/);
  await p.getByRole('status').filter({ hasText: 'Document mentions are hidden' }).waitFor({ state: 'detached' });
  await entity.getByRole('heading', { name: name(C) }).waitFor();
  // A document selected while the layer is off says so, and offers the layer back.
  await p.goto(`${base}/graph?view=overview&sel=doc:7001`);
  await p.getByText('Document mentions are hidden, so this selection is not on the map.').waitFor();
  await p.getByRole('button', { name: 'Show document mentions' }).click();
  await document.getByRole('heading', { name: 'Synthetic source 7001' }).waitFor();
  // A mention the archive no longer records has a clear state and leads to its entity.
  await p.goto(`${base}/graph?view=overview&layer=mentions&sel=${encodeURIComponent(`men:7009~${C}`)}`);
  await p.getByText('This document mention is no longer on the map.').waitFor();
  await p.getByRole('button', { name: `Select ${name(C)}` }).click();
  await entity.getByRole('heading', { name: name(C) }).waitFor();

  // A mention whose entity the owner filter removed still leads to its document, which stays on the map.
  await p.goto(`${base}/graph?view=overview&layer=mentions&owner=hide&sel=${encodeURIComponent(`men:7001~${owner}`)}`);
  await p.getByText('This document mention is no longer on the map.').waitFor();
  await p.getByRole('button', { name: 'Select Document 7001' }).click();
  await document.getByRole('heading', { name: 'Synthetic source 7001' }).waitFor();
  // Filters that hide every relationship still leave the layer one click away, and the documents draw without a link.
  await p.goto(`${base}/graph?view=overview&fam=doclinks`);
  await p.getByText('Your filters hide every link on the map.', { exact: true }).waitFor();
  await p.getByRole('button', { name: 'Document mentions', exact: true }).click();
  await p.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
  await p.getByRole('status').filter({ hasText: 'All 7 drawn' }).waitFor();
  // A pan and a zoom there survive hiding and showing the layer, though the map leaves for the empty state between,
  // hiding clears the selection of an entity only documents place, and showing appends the layer to the query.
  await p.goto(`${base}/graph?view=overview&layer=mentions&fam=doclinks&sel=${ONLY}`);
  await p.getByRole('status').filter({ hasText: 'All 7 drawn' }).waitFor();
  await settle();
  await p.getByRole('button', { name: 'Zoom in' }).click();
  await p.getByRole('button', { name: 'Zoom in' }).click();
  await settle();
  const box = await p.getByRole('img', { name: /^Map of the archive:/ }).boundingBox();
  await p.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await p.mouse.down();
  await p.mouse.move(box.x + box.width / 2 + 120, box.y + box.height / 2 + 60, { steps: 6 });
  await p.mouse.up();
  await settle();
  const moved = await camera();
  await toggle.click();
  await p.getByText('Your filters hide every link on the map.', { exact: true }).waitFor();
  assert.equal(new URL(p.url()).searchParams.get('sel'), null, 'hiding the layer clears the selection');
  // A resize past the phone width and back, while the empty state shows, keeps the camera too.
  await p.setViewportSize({ width: 700, height: 900 });
  await p.waitForTimeout(300);
  await p.setViewportSize({ width: 1440, height: 900 });
  await p.getByText('Your filters hide every link on the map.', { exact: true }).waitFor();
  // A mention the archive drops while the layer is hidden does not come back when the layer shows again.
  const dropped = MENTIONS.splice(MENTIONS.findIndex(item => item.doc_id === 7002), 1);
  await toggle.click();
  await p.getByRole('status').filter({ hasText: '6 document mentions match the owner filter. All 6 drawn' }).waitFor();
  MENTIONS.push(...dropped);
  MENTIONS.sort((x, y) => (x.key < y.key ? -1 : 1));
  assert.equal(new URL(p.url()).search, '?view=overview&fam=doclinks&layer=mentions');
  await settle();
  const back = await camera();
  assert.ok(Math.abs(back[0] - moved[0]) < 1e-9 && Math.abs(back[1] - moved[1]) <= 0.5 && Math.abs(back[2] - moved[2]) <= 0.5,
    `the camera returns to ${moved.join(', ')}, not ${back.join(', ')}`);
  // With the map drawn, the phone width replaces it with the group list; back at full width the camera returns.
  await p.setViewportSize({ width: 700, height: 900 });
  await p.getByRole('img', { name: /^Map of the archive:/ }).waitFor({ state: 'detached' });
  await p.setViewportSize({ width: 1440, height: 900 });
  await p.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
  await settle();
  const wide = await camera();
  assert.ok(Math.abs(wide[0] - back[0]) < 1e-9 && Math.abs(wide[1] - back[1]) <= 0.5 && Math.abs(wide[2] - back[2]) <= 0.5,
    `after the phone list the camera returns to ${back.join(', ')}, not ${wide.join(', ')}`);

  // 6. Separate counts, and the owner filter applies to both layers; the other filters are labeled as relationship filters.
  requests.length = 0;
  await open('&layer=mentions&owner=hide');
  await p.getByRole('status').filter({ hasText: '6 document mentions match the owner filter. All 6 drawn, in 5 documents.' }).waitFor();
  assert.equal(requests.at(-1).searchParams.get('owner'), 'hide');
  assert.match(await caption(), /The owner is hidden\./);
  await p.getByRole('button', { name: /^Filters/ }).filter({ visible: true }).first().click();
  const sheet = p.getByRole('dialog');
  for (const legend of ['Relationship families · entity relationships', 'Support · entity relationships', 'Evidence documents per link · entity relationships', 'Owner · relationships and document mentions'])
    await sheet.getByText(legend, { exact: true }).waitFor();
  await p.keyboard.press('Escape');

  // 7. Hiding the layer while a page is pending: the late page draws nothing.
  await open();
  const quiet = await frame();
  let release;
  hold = new Promise(resolve => { release = resolve; });
  const pending = p.waitForRequest('**/api/graph/mentions?*');
  await toggle.click();
  await pending;
  await toggle.click();
  await p.waitForURL(url => !url.searchParams.has('layer'));
  release();
  hold = null;
  await settle();
  const late = await frame();
  assert.equal(late.segments.length, quiet.segments.length, 'no mention line after the layer was hidden');
  assert.doesNotMatch(await caption(), /document mention/);

  // 8. From a mention to an entity's evidence when the reader may open none of its documents: the server sends each
  // document with a blank title, date and type and its records without quotes, and the cards read "Untitled document".
  await p.route('**/api/graph/node/*', async route => {
    const response = await route.fetch(), body = await response.json();
    for (const doc of Object.values(body.documents ?? {})) for (const key in doc) doc[key] = null;
    await route.fulfill({ response, json: body });
  });
  let opened = null;
  await p.route('**/api/graph/link?*', async route => {
    const response = await route.fetch(), body = await response.json();
    for (const record of body.records) Object.assign(record, { quotes: [], rationale: null });
    opened = body;
    await route.fulfill({ response, json: body });
  });
  await open(`&layer=mentions&sel=${A}`);
  await entity.getByRole('list', { name: /^Documents that mention / }).getByRole('button', { name: /Document 7001/ }).click();
  await document.getByRole('list', { name: 'Entities this document mentions' }).getByRole('button').filter({ hasText: name(C) }).click();
  await p.waitForURL(url => url.searchParams.get('sel') === C);
  await entity.getByRole('list', { name: `Links of ${name(C)}` }).getByRole('button').first().click();
  const evidence = p.getByRole('region', { name: 'Inspector: link' });
  await evidence.getByText('No quote stored for this document.').first().waitFor();
  const cards = evidence.getByRole('article');
  assert.equal(await cards.count(), opened.records.length, 'one card per record');
  assert.deepEqual(await cards.evaluateAll(items => items.map(item => item.getAttribute('aria-label'))),
    opened.records.map(() => 'Untitled document'));
  assert.doesNotMatch(await evidence.innerText(), /Synthetic archive|Rationale/);
  await context.close();
} finally { await browser.close(); }

// 8. The second desktop gate: 3,000 relationships and 12,000 mentions from the synthetic service.
await runGate({ base, artifacts, errors, archive: 'mentions', relationships: 3000, mentions: 12000, file: 'mentions-gate.json',
  fixture: '3,000 entity relationships on distinct pairs and 12,000 document mentions in 4,000 documents, 2,000 entities',
  url: '/graph?view=overview&density=full&layer=mentions',
  loaded: ['All 3,000 loaded: 3,000 drawn at this density, 0 omitted.', '12,000 document mentions match the owner filter. All 12,000 drawn'] });
assert.deepEqual(errors, []);
console.log('Graph overview mentions browser checks passed');
