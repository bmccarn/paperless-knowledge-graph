/** Overview: group selection in the URL, the top entities, the sortable list, the phone sheet, the states, individual relationships and the timings. */
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ['localhost', '127.0.0.1'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-overview-ui');
await mkdir(artifacts, { recursive: true });

/** A seeded archive with preferential attachment: a few entities with many links, most with one or two. */
function synthetic(entities, pairs) {
  let state = 7;
  const random = () => ((state = (state * 1664525 + 1013904223) >>> 0) / 4294967296);
  const labels = ['Person', 'Organization', 'Address', 'FinancialItem', 'Contract', 'InsurancePolicy', 'Product', 'Event', 'Condition', 'Location'];
  const nodes = Array.from({ length: entities }, (_, at) => [`s-${String(at).padStart(6, '0')}`, labels[Math.floor(random() * labels.length)], `Entity ${at}`, 1 + Math.floor(random() ** 3 * 40), 1]);
  const seen = new Set(), links = [], ends = [];
  while (links.length < pairs) {
    const a = Math.floor(random() * entities);
    const b = ends.length && random() < 0.6 ? ends[Math.floor(random() * ends.length)] : Math.floor(random() * entities);
    const [source, target] = a < b ? [a, b] : [b, a];
    if (a === b || seen.has(`${source}-${target}`)) continue;
    seen.add(`${source}-${target}`); ends.push(a, b);
    links.push([source, target, 1 + Math.floor(random() * 4), random() < 0.2 ? 2 : 0, 1 << Math.floor(random() * 10)]);
  }
  links.sort((p, q) => p[0] - q[0] || p[1] - q[1]);
  return { version: `synthetic-${entities}-${pairs}`, columns: ['id', 'label', 'name', 'evidence_doc_count', 'link_count'], nodes,
    link_columns: ['source', 'target', 'weight', 'support', 'families'], links, owner: null, unlinked: 0, truncated: false };
}

const browser = await chromium.launch();
const errors = [];
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  page.setDefaultTimeout(15000);
  page.on('pageerror', error => errors.push(error.message));

  // The fit view of an archive with real proportions: 61 groups from 4 to 196 entities and 348 small groups.
  // The canvas records the text and dots of its latest frame, in screen pixels. A frame draws in one task, so a read
  // between tasks sees a whole frame.
  const map = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  map.setDefaultTimeout(15000);
  map.on('pageerror', error => errors.push(error.message));
  await map.addInitScript(() => {
    const frame = window.__overviewFrame = { texts: [], dots: [] };
    const { clearRect, fillText, fill, arc } = CanvasRenderingContext2D.prototype;
    // Each dot is one arc and one fill of the current path.
    let pending = null;
    CanvasRenderingContext2D.prototype.arc = function (x, y, r, ...rest) { pending = [x, y, r]; return arc.call(this, x, y, r, ...rest); };
    CanvasRenderingContext2D.prototype.clearRect = function (...args) {
      if (this.canvas.isConnected) { frame.texts = []; frame.dots = []; }
      return clearRect.apply(this, args);
    };
    CanvasRenderingContext2D.prototype.fillText = function (text, x, y, ...rest) {
      const at = new DOMPoint(x, y).matrixTransform(this.getTransform());
      const scale = this.getTransform().a / devicePixelRatio;
      const width = this.measureText(text).width * scale, size = Math.round(Number(/(\d+)px/.exec(this.font)[1]) * scale);
      const x0 = (at.x / devicePixelRatio) - (this.textAlign === 'center' ? width / 2 : 0);
      frame.texts.push({ text, size, box: { x0, y0: at.y / devicePixelRatio - size / 2, x1: x0 + width, y1: at.y / devicePixelRatio + size / 2 } });
      return fillText.call(this, text, x, y, ...rest);
    };
    CanvasRenderingContext2D.prototype.fill = function (...args) {
      if (!args.length && pending && this.canvas.isConnected) {
        const [x, y, r] = pending;
        const at = new DOMPoint(x, y).matrixTransform(this.getTransform());
        frame.dots.push({ x: at.x / devicePixelRatio, y: at.y / devicePixelRatio, r: r * this.getTransform().a / devicePixelRatio });
      }
      pending = null;
      return fill.apply(this, args);
    };
  });
  // The layout checks below were measured on the map without the owner.
  await map.goto(`${base}/graph?view=overview&owner=hide`);
  await map.getByRole('img', { name: /^Map of the archive: 2,227 entities in 61 groups and 348 small groups\.$/ }).waitFor();
  // The fit view draws group names, which detail zoom does not.
  await map.waitForFunction(() => window.__overviewFrame.texts.some(text => text.size === 15));
  await map.waitForTimeout(500);
  const { texts, dots } = await map.evaluate(() => window.__overviewFrame);
  const hits = (p, q) => p.x0 < q.x1 && p.x1 > q.x0 && p.y0 < q.y1 && p.y1 > q.y0;
  // No text covers other text, and no group name covers the band, whose dots are the 1.4 px ones.
  const apart = ({ texts, dots }) => {
    for (let i = 0; i < texts.length; i++) for (let j = i + 1; j < texts.length; j++)
      assert.ok(!hits(texts[i].box, texts[j].box), `"${texts[i].text}" overlaps "${texts[j].text}"`);
    const small = dots.filter(dot => Math.abs(dot.r - 1.4) < 0.01);
    const band = { x0: Math.min(...small.map(dot => dot.x - dot.r)), y0: Math.min(...small.map(dot => dot.y - dot.r)),
      x1: Math.max(...small.map(dot => dot.x + dot.r)), y1: Math.max(...small.map(dot => dot.y + dot.r)) };
    for (const text of texts.filter(text => text.size === 15)) assert.ok(!hits(text.box, band), `"${text.text}" covers the small groups band`);
  };
  // Group names are the 15 px text; the 12 largest groups, from the list, are all named.
  const names = texts.filter(text => text.size === 15).map(text => text.text);
  await map.getByRole('button', { name: 'Show as list' }).click();
  const largest = (await map.getByRole('table', { name: 'Groups of the archive' }).locator('tbody tr td:first-child').allInnerTexts()).slice(0, 12);
  await map.getByRole('button', { name: 'Show as list' }).click();
  assert.ok(names.length >= 12, `at least 12 group names at the fit zoom: ${names.join(', ')}`);
  assert.deepEqual(largest.filter(name => !names.includes(name.trim())), [], 'the 12 largest groups are named');
  apart({ texts, dots });
  // The small groups caption sits on its own line above every dot, and no group name covers it.
  const caption = texts.filter(text => text.text === 'Small groups' || /^348 groups of 2 or 3 entities$/.test(text.text));
  assert.equal(caption.length, 2);
  const firstDot = Math.min(...dots.map(dot => dot.y - dot.r));
  assert.ok(caption.every(text => text.box.y1 <= firstDot), `the caption ends at ${Math.max(...caption.map(text => text.box.y1))} px, above the first dot at ${firstDot} px`);
  assert.ok(dots.length > 2000, `${dots.length} dots drawn`);
  await map.screenshot({ path: path.join(artifacts, 'map-1440.png') });
  // A selected group's name always shows, but zoomed out it still keeps off the band. Upland Electric sits just below
  // the band; after two steps out, its name has room neither above nor below its circle.
  await map.getByRole('button', { name: 'Show as list' }).click();
  await map.getByRole('table', { name: 'Groups of the archive' }).getByRole('button', { name: 'Upland Electric', exact: true }).click();
  await map.getByRole('button', { name: 'Show as list' }).click();
  await map.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
  for (let at = 0; at < 2; at++) {
    await map.getByRole('button', { name: 'Zoom out' }).click();
    await map.waitForTimeout(400);
  }
  const zoomed = await map.evaluate(() => window.__overviewFrame);
  assert.ok(zoomed.texts.some(text => text.text === 'Upland Electric'), 'the selected group is named');
  apart(zoomed);
  // The legend starts collapsed over the canvas and keeps its state, as on Focus.
  const legend = map.getByRole('button', { name: 'Legend' });
  assert.equal(await legend.getAttribute('aria-expanded'), 'false');
  await legend.click();
  await map.getByRole('list', { name: 'Kinds', exact: true }).waitFor();
  await map.reload();
  await map.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
  assert.equal(await map.getByRole('button', { name: /legend/i }).getAttribute('aria-expanded'), 'true');
  await map.close();

  // Selecting a group writes sel=grp:<id> and lists its 10 entities with the most evidence documents.
  // The owner is on the map by default; hiding it removes exactly its 15 relationships.
  await page.goto(`${base}/graph?view=overview`);
  await page.getByRole('status').filter({ hasText: '2,120 relationships match the filters.' }).waitFor();
  assert.equal(await page.getByRole('status').filter({ hasText: 'The owner is hidden.' }).count(), 0);
  await page.goto(`${base}/graph?view=overview&owner=hide`);
  await page.getByRole('img', { name: /^Map of the archive: 2,227 entities in 61 groups and 348 small groups\.$/ }).waitFor();
  await page.getByRole('status').filter({ hasText: /2,105 relationships match the filters\. 1,000 loaded: [\d,]+ drawn at this density, [\d,]+ omitted\. 1,105 not loaded yet\. 412 entities link only to documents and 12 only to the owner\. The owner is hidden\./ }).waitFor();
  await page.setViewportSize({ width: 1440, height: 600 });
  await page.getByRole('button', { name: 'Show as list' }).click();
  const table = page.getByRole('table', { name: 'Groups of the archive' });
  const sizes = async () => (await table.locator('tbody tr td:nth-child(2)').allInnerTexts()).map(Number);
  const descending = await sizes();
  assert.equal(descending.length, 61);
  assert.deepEqual(descending, [...descending].sort((a, b) => b - a), 'the list opens largest first');
  // The list scrolls inside the page frame: the last group is reachable on a short screen.
  const list = await page.getByRole('region', { name: 'Groups' }).evaluate(section => ({
    bottom: section.getBoundingClientRect().bottom, scrolls: section.scrollHeight > section.clientHeight }));
  assert.ok(list.bottom <= 600 && list.scrolls, `the list scrolls inside the window: ${JSON.stringify(list)}`);
  await page.setViewportSize({ width: 1440, height: 900 });
  await table.getByRole('button', { name: 'Entities' }).click();
  assert.equal(await table.getByRole('columnheader', { name: 'Entities' }).getAttribute('aria-sort'), 'ascending');
  assert.deepEqual(await sizes(), [...descending].reverse());
  const history = await page.evaluate(() => window.history.length);
  await table.getByRole('button', { name: 'Harbor Mutual Insurance', exact: true }).click();
  await page.waitForURL(url => url.searchParams.get('sel') === 'grp:nb-money-0');
  assert.equal(await page.evaluate(() => window.history.length), history, 'a selection replaces the history entry, as on Focus');
  const group = page.getByRole('region', { name: 'Inspector: group' });
  await group.getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();
  const top = group.getByRole('list', { name: 'The 10 entities with the most evidence documents' }).getByRole('listitem');
  assert.equal(await top.count(), 10);
  const docs = (await top.allInnerTexts()).map(text => Number(/(\d+) docs?/.exec(text)[1]));
  assert.deepEqual(docs, [...docs].sort((a, b) => b - a));
  await page.getByRole('button', { name: 'Show as list' }).click();

  // A top entity selects it on the map; its group link goes back; Open in Focus leaves Overview.
  await top.filter({ hasText: 'Vehicle 1014' }).getByRole('button').click();
  await page.waitForURL(url => !url.searchParams.get('sel')?.startsWith('grp:'));
  const entity = page.getByRole('region', { name: 'Inspector: entity' });
  await entity.getByRole('heading', { name: 'Vehicle 1014' }).waitFor();
  // The lead is also a neighbor row in Relationships, which opens the pair; the exact name is the group link.
  await entity.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button', { name: /^Harbor Mutual Insurance/ }).waitFor();
  await entity.getByRole('button', { name: 'Harbor Mutual Insurance', exact: true }).click();
  await page.waitForURL(url => url.searchParams.get('sel') === 'grp:nb-money-0');
  await group.getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();
  await page.screenshot({ path: path.join(artifacts, 'group-1440.png') });

  // A stale group key selects nothing; the map still draws.
  await page.goto(`${base}/graph?view=overview&sel=grp:nb-gone`);
  await page.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
  assert.equal(await page.getByRole('region', { name: /^Inspector:/ }).count(), 0);

  // Filters regroup the map; a filter that hides every link offers a reset.
  await page.goto(`${base}/graph?view=overview&owner=hide&fam=places`);
  await page.getByRole('status').filter({ hasText: /Your filters hide the links of \d+ entities\./ }).waitFor();
  await page.goto(`${base}/graph?view=overview&fam=doclinks`);
  await page.getByText('Your filters hide every link on the map.', { exact: true }).waitFor();
  await page.getByRole('button', { name: 'Reset filters' }).last().click();
  await page.getByRole('img', { name: /^Map of the archive: \d[\d,]* entities/ }).waitFor();

  // Empty, load error with Retry, and an arranging error.
  await page.route('**/api/graph/overview', route => route.fulfill({ json: { ...synthetic(1, 0), nodes: [], unlinked: 5 } }));
  await page.goto(`${base}/graph?view=overview`);
  await page.getByText('No links between entities yet.', { exact: true }).waitFor();
  await page.getByText('Run a sync, then come back. 5 entities link only to documents.', { exact: true }).waitFor();
  await page.getByRole('link', { name: 'Search entities' }).waitFor();
  await page.unroute('**/api/graph/overview');
  let fail = true;
  await page.route('**/api/graph/overview', route => (fail ? route.fulfill({ status: 503, json: { detail: 'Neo4j is down' } }) : route.fallback()));
  await page.goto(`${base}/graph?view=overview`);
  await page.getByText('The archive map did not load.', { exact: true }).waitFor();
  fail = false;
  await page.getByRole('button', { name: 'Retry' }).click();
  await page.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
  await page.unroute('**/api/graph/overview');
  await page.route('**/api/graph/overview', route => route.fulfill({ json: { ...synthetic(10, 9), links: [[0, 99, 1, 0, 1]] } }));
  await page.goto(`${base}/graph?view=overview`);
  await page.getByText('The archive map could not be arranged.', { exact: true }).waitFor();
  await page.getByText('A link names node 0 or 99, outside the 10 nodes.', { exact: true }).waitFor();
  await page.unroute('**/api/graph/overview');

  // Phone: no canvas; a group row opens a sheet, and a row there opens Focus.
  const phone = await browser.newPage({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });
  phone.setDefaultTimeout(15000);
  phone.on('pageerror', error => errors.push(error.message));
  await phone.goto(`${base}/graph?view=overview&owner=hide`);
  const rows = phone.getByRole('list', { name: 'Groups' }).getByRole('button');
  await rows.first().waitFor();
  assert.equal(await phone.getByRole('img', { name: /^Map of the archive:/ }).count(), 0);
  assert.equal(await rows.count(), 61);
  assert.ok((await rows.first().boundingBox()).height >= 56);
  await rows.filter({ hasText: 'Harbor Mutual Insurance' }).click();
  const sheet = phone.getByRole('dialog', { name: 'Harbor Mutual Insurance' });
  await sheet.getByText('47 entities and 53 links. Open one in Focus.', { exact: true }).waitFor();
  assert.equal(await sheet.getByRole('list', { name: 'Most documented' }).getByRole('button').count(), 10);
  await phone.screenshot({ path: path.join(artifacts, 'sheet-390.png') });
  await sheet.getByRole('button', { name: /^Vehicle 1014/ }).click();
  await phone.waitForURL(url => !url.searchParams.has('view') && url.searchParams.has('focus'));
  await phone.close();

  // Individual relationships: two from A to B of different types, one from B to A and one from the owner. Three
  // documents support one of them, which still counts once. Pages hold two relationships, so A's list has two pages.
  const ids = ['rel-a', 'rel-b', 'rel-c', 'rel-d', 'rel-e', 'rel-owner'];
  const entityNames = { 'rel-a': 'Avery Holdings', 'rel-b': 'Brook Lending', 'rel-c': 'Cedar Title', 'rel-d': 'Dune Escrow', 'rel-e': 'Elm Appraisal', 'rel-owner': 'Rowan Vale' };
  const rel = (source, type, target, family, state, records) => ({ key: `${source}~${type}~${target}`, source, target, type, family,
    support_state: state, stated_count: records.filter(record => !record.inferred).length, inferred_count: records.filter(record => record.inferred).length, records });
  const record = (doc_id, inferred = false) => ({ doc_id, inferred, confidence: 0.9 });
  const archive = [
    rel('rel-a', 'EMPLOYED_BY', 'rel-b', 'parties', 'supported', [record(1), record(2), record(3)]),
    rel('rel-a', 'PAID_TO', 'rel-b', 'money', 'inferred', [record(4, true)]),
    rel('rel-b', 'COVERS', 'rel-a', 'coverage', 'mixed', [record(5), record(6, true)]),
    rel('rel-owner', 'RELATED_TO', 'rel-a', 'loose', 'supported', [record(7)]),
    ...['rel-c', 'rel-d', 'rel-e'].map((target, at) => rel('rel-a', 'ASSOCIATED_WITH', target, 'other', 'supported', [record(8 + at)])),
  ].sort((p, q) => (p.key < q.key ? -1 : 1));
  let denied = false, version = 'v';
  const requests = [];
  await page.route('**/api/graph/overview', route => route.fulfill({ json: { version: 'relationships', columns: ['id', 'label', 'name', 'evidence_doc_count', 'link_count'],
    nodes: ids.map(id => [id, id === 'rel-owner' ? 'Person' : 'Organization', entityNames[id], 3, 1]), link_columns: ['source', 'target', 'weight', 'support', 'families'],
    links: [[0, 1, 6, 1, 0b111], [0, 2, 1, 0, 1 << 9], [0, 3, 1, 0, 1 << 9], [0, 4, 1, 0, 1 << 9], [0, 5, 1, 0, 1 << 8]], owner: 5, unlinked: 0, truncated: false } }));
  await page.route('**/api/graph/relationships?*', route => {
    const query = new URL(route.request().url()).searchParams;
    requests.push(Object.fromEntries(query));
    if (denied) return route.fulfill({ status: 503, json: { detail: 'graph_unavailable' } });
    const ends = item => [item.source, item.target];
    const matches = archive.filter(item => !(query.get('owner') === 'hide' && ends(item).includes('rel-owner'))
      && (!query.get('entity') || ends(item).includes(query.get('entity'))) && (!query.get('neighbor') || ends(item).includes(query.get('neighbor'))));
    const page = matches.filter(item => item.key > (query.get('after') ?? '')).slice(0, Math.min(2, Number(query.get('limit'))));
    route.fulfill({ json: { version, total: matches.length, relationships: page, owner: 'rel-owner',
      next: page.length && page.at(-1).key < matches.at(-1).key ? page.at(-1).key : null,
      nodes: Object.fromEntries(page.flatMap(ends).map(id => [id, { label: 'Organization', name: entityNames[id] }])),
      documents: Object.fromEntries(page.flatMap(item => item.records).map(({ doc_id }) => [doc_id, { title: `Synthetic letter ${doc_id}`, date: '2026-03-04', doc_type: 'letter' }])) } });
  });
  await page.route('**/api/graph/link?*', route => {
    const query = new URL(route.request().url()).searchParams;
    const item = archive.find(entry => entry.key === `${query.get('source')}~${query.get('type')}~${query.get('target')}`);
    route.fulfill({ json: { records: item.records.map(({ doc_id, inferred, confidence }) => ({ doc_id, inferred, confidence,
      quotes: [`${entityNames[item.source]} and ${entityNames[item.target]} appear in letter ${doc_id}.`], rationale: inferred ? 'Read from the payment terms.' : null })) } });
  });
  await page.goto(`${base}/graph?view=overview&sel=rel-a`);
  await page.getByRole('status').filter({ hasText: '7 relationships match the filters.' }).waitFor();
  const inspected = page.getByRole('region', { name: 'Inspector: entity' });
  const relationships = inspected.getByRole('region', { name: 'Relationships' });
  await relationships.getByRole('heading', { name: 'Relationships 7' }).waitFor();
  await relationships.getByRole('list', { name: 'Relationships by neighbor' }).getByText('1 relationship loaded').first().waitFor();
  await relationships.getByRole('button', { name: 'Load more (2 of 7)' }).click();
  await relationships.getByRole('button', { name: 'Load more (4 of 7)' }).click();
  await relationships.getByRole('button', { name: 'Load more (6 of 7)' }).click();
  const neighborRows = relationships.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button');
  await neighborRows.nth(4).waitFor();
  assert.deepEqual((await neighborRows.allInnerTexts()).map(text => text.split('\n')[0]),
    ['Cedar Title', 'Dune Escrow', 'Elm Appraisal', 'Brook Lending', 'Rowan Vale'], 'one row per neighbor in key order, no duplicates across pages');
  await neighborRows.filter({ hasText: 'Brook Lending' }).getByText('3 relationships').waitFor();
  await neighborRows.filter({ hasText: 'Brook Lending' }).click();
  await page.waitForURL(url => url.searchParams.get('sel') === 'pair:rel-a~rel-b');
  const pairPanel = page.getByRole('region', { name: 'Inspector: relationships' });
  await pairPanel.getByText('3 relationships match the filters. Each type and direction counts once, however many documents support it.').waitFor();
  await pairPanel.getByRole('button', { name: 'Load more (2 of 3)' }).click();
  const rows3 = pairPanel.getByRole('list', { name: 'Individual relationships' }).locator(':scope > li');
  await rows3.nth(2).waitFor();
  assert.deepEqual(await rows3.evaluateAll(items => items.map(item => item.dataset.key)), ['rel-a~EMPLOYED_BY~rel-b', 'rel-a~PAID_TO~rel-b', 'rel-b~COVERS~rel-a']);
  const texts3 = (await rows3.allInnerTexts()).map(text => text.replace(/\s+/g, ' '));
  assert.match(texts3[0], /^Avery Holdings Brook Lending Employed by Supported 3 documents/);
  assert.match(texts3[1], /^Avery Holdings Brook Lending Paid to Inferred 1 document/);
  assert.match(texts3[2], /^Brook Lending Avery Holdings Covers Mixed Stated in 1, inferred in 1 2 documents/);
  await rows3.nth(2).getByRole('button', { name: /^Show evidence/ }).click();
  const cards = rows3.nth(2).getByRole('article');
  await cards.nth(1).getByText('Brook Lending and Avery Holdings appear in letter 6.', { exact: false }).waitFor();
  assert.deepEqual(await cards.evaluateAll(items => items.map(item => item.querySelector('header span').textContent)), ['Stated', 'Inferred']);
  await page.screenshot({ path: path.join(artifacts, 'pair-1440.png') });
  // A pair with no match still names both entities, from the map: an empty page names no entities.
  const empty = route => route.fulfill({ json: { version: 'v', total: 0, relationships: [], owner: 'rel-owner', next: null, nodes: {}, documents: {} } });
  await page.route('**/api/graph/relationships?*neighbor=*', empty);
  await page.reload();
  await pairPanel.getByText('No relationship between them matches the filters.').waitFor();
  assert.equal((await pairPanel.getByRole('heading').innerText()).replace(/\s+/g, ' '), 'Avery Holdings and Brook Lending');
  await page.unroute('**/api/graph/relationships?*neighbor=*', empty);
  // Hiding the owner removes exactly its relationship; showing it restores the same identities.
  await page.goto(`${base}/graph?view=overview&sel=rel-a&owner=hide`);
  await page.getByRole('status').filter({ hasText: '6 relationships match the filters.' }).waitFor();
  await relationships.getByRole('heading', { name: 'Relationships 6' }).waitFor();
  await page.goto(`${base}/graph?view=overview&sel=rel-a&owner=show`);
  await relationships.getByRole('heading', { name: 'Relationships 7' }).waitFor();
  assert.ok(requests.some(query => query.owner === 'hide') && requests.every(query => query.owner === 'hide' || query.owner === 'show'));
  // An access failure shows neither relationships nor counts, and Retry recovers.
  denied = true;
  await page.goto(`${base}/graph?view=overview&sel=rel-a`);
  await page.getByRole('status').filter({ hasText: 'The relationship count did not load.' }).waitFor();
  await relationships.getByText('The relationships did not load.', { exact: false }).waitFor();
  assert.equal(await relationships.getByRole('heading', { name: 'Relationships' }).innerText(), 'Relationships');
  assert.equal(await relationships.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button').count(), 0);
  denied = false;
  await relationships.getByRole('button', { name: 'Retry' }).click();
  await relationships.getByRole('heading', { name: 'Relationships 7' }).waitFor();
  // A later page that fails keeps the loaded rows and the outstanding count; Retry loads the same page once.
  await relationships.getByRole('button', { name: 'Load more (2 of 7)' }).waitFor();
  denied = true;
  await relationships.getByRole('button', { name: 'Load more (2 of 7)' }).click();
  await relationships.getByText('More relationships did not load: 2 loaded, 5 remaining.', { exact: false }).waitFor();
  await relationships.getByRole('heading', { name: 'Relationships 7' }).waitFor();
  assert.equal(await relationships.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button').count(), 2);
  denied = false;
  await relationships.getByRole('button', { name: 'Retry' }).click();
  await relationships.getByRole('button', { name: 'Load more (4 of 7)' }).waitFor();
  assert.equal(await relationships.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button').count(), 4);
  // The inspector must never append a page from a different version of the archive.
  version = 'changed';
  const startRequest = requests.length;
  await relationships.getByRole('button', { name: 'Load more (4 of 7)' }).click();
  await relationships.getByRole('button', { name: /^Load more \([26] of 7\)/ }).waitFor();
  assert.equal(await relationships.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button').count(), 2,
    'a changed version restarts the inspector from the first page');
  assert.deepEqual(requests.slice(startRequest).filter(q => q.entity === 'rel-a').map(q => Boolean(q.after)), [true, false]);
  await relationships.getByRole('button', { name: 'Load more (2 of 7)' }).click();
  await relationships.getByRole('button', { name: 'Load more (4 of 7)' }).waitFor();
  for (const pattern of ['**/api/graph/overview', '**/api/graph/relationships?*', '**/api/graph/link?*']) await page.unroute(pattern);

  // Timings on large synthetic archives, reported for the thresholds (worker 1.5 s, 30 fps, response 1.5 MB).
  for (const [count, pairs] of [[2500, 2300], [3500, 3100], [8000, 6000]]) {
    const body = synthetic(count, pairs);
    const size = Buffer.byteLength(JSON.stringify(body));
    await page.route('**/api/graph/overview', route => route.fulfill({ json: body }));
    await page.goto(`${base}/graph?view=overview`);
    await page.getByRole('img', { name: /^Map of the archive:/ }).waitFor({ timeout: 30000 });
    const arrange = await page.evaluate(() => performance.getEntriesByName('overview-arrange').at(-1)?.duration);
    const canvas = await page.getByRole('img', { name: /^Map of the archive:/ }).boundingBox();
    await page.mouse.move(canvas.x + canvas.width / 2, canvas.y + canvas.height / 2);
    const frames = page.evaluate(() => new Promise(resolve => {
      let count = 0; const start = performance.now();
      const step = now => { count++; if (now - start < 1000) requestAnimationFrame(step); else resolve(count * 1000 / (now - start)); };
      requestAnimationFrame(step);
    }));
    for (let at = 0; at < 10; at++) { await page.mouse.wheel(0, at < 5 ? -120 : 120); await page.waitForTimeout(80); }
    const fps = await frames;
    const name = await page.getByRole('img', { name: /^Map of the archive:/ }).getAttribute('aria-label');
    console.log(`overview timing: ${count} entities, ${body.links.length} pairs, ${(size / 1e6).toFixed(2)} MB, arrange ${Math.round(arrange)} ms, ${Math.round(fps)} fps while zooming; ${name}`);
    assert.ok(Number.isFinite(arrange), 'the page records the overview-arrange measure');
    await page.unroute('**/api/graph/overview');
  }
  assert.deepEqual(errors, []);
  console.log('Graph overview browser checks passed');
} finally { await browser.close(); }
