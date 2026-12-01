/**
 * Overview density: omitted matches at low density, Show every match across pages and its failures, group anchors
 * through a density change, and the desktop gate with 15,000 relationships from the synthetic service.
 *
 * The gate's thresholds apply with UI_PERF_GATE=1 on the reference desktop; UI_PERF_GPU=1 launches Chromium on the
 * hardware GPU. Without them (CI) the suite checks the draw and reports the timings.
 */
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ['localhost', '127.0.0.1'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-overview-density-ui');
await mkdir(artifacts, { recursive: true });
const gate = process.env.UI_PERF_GATE === '1';

/**
 * An archive of 4,372 relationships. A high-degree owner leads a group of 150; 20 groups of a lead and 5 members are
 * joined in a ring of leads, whose 20 links weigh 40 down to 21 documents; the line from lead 1 to its first member
 * groups 3 relationships in both directions. 4,100 relationships join 8,200 entities the capped map leaves out.
 * Members come before their lead in id order, so label propagation keeps each star as one group.
 */
function archive() {
  const nodes = [], relationships = [];
  const add = (label, name, documents) => { const id = `d-${String(nodes.length).padStart(5, '0')}`; nodes.push([id, label, name, documents, 0]); return id; };
  const rel = (source, type, family, target, documents = 1, inferred = false) => relationships.push({
    key: `${source}~${type}~${target}`, source, target, type, family, support_state: inferred ? 'inferred' : 'supported',
    stated_count: inferred ? 0 : documents, inferred_count: inferred ? documents : 0,
    records: Array.from({ length: documents }, (_, n) => ({ doc_id: 9000 + n, inferred, confidence: 0.8 })) });
  const contacts = Array.from({ length: 150 }, (_, n) => add('Organization', `Contact ${n + 1}`, 1));
  const owner = add('Person', 'Avery Quill', 90);
  for (const contact of contacts) rel(owner, 'EMPLOYED_BY', 'parties', contact);
  const leads = [], members = [];
  for (let group = 1; group <= 20; group++) {
    const own = Array.from({ length: 5 }, (_, n) => add('Person', `Member ${group}.${n + 1}`, 1));
    const lead = add('Organization', `Lead ${group}`, 60 - group);
    for (const member of own) rel(lead, 'PAID_TO', 'money', member);
    leads.push(lead); members.push(own);
  }
  // The grouped line: three relationships of one pair, in both directions.
  rel(leads[0], 'COVERS', 'coverage', members[0][0]);
  rel(members[0][0], 'EMPLOYED_BY', 'parties', leads[0]);
  const ring = leads.map((lead, at) => [lead, leads[(at + 1) % leads.length], 40 - at]);
  for (const [a, b, documents] of ring) rel(a, 'RELATED_TO', 'loose', b, documents);
  const offMap = [];
  for (let n = 0; n < 4100; n++) {
    const a = `z-${String(2 * n).padStart(5, '0')}`, b = `z-${String(2 * n + 1).padStart(5, '0')}`;
    rel(a, 'OWNS_VEHICLE', 'other', b, 1, n % 5 === 0);
    offMap.push(relationships.at(-1).key);
  }
  relationships.sort((p, q) => (p.key < q.key ? -1 : 1));
  // The compact Overview: one row per pair of entities on the map, with the union of documents and the families.
  const at = new Map(nodes.map((node, index) => [node[0], index]));
  const bits = ['parties', 'money', 'coverage', 'health', 'service', 'places', 'time', 'doclinks', 'loose', 'other'];
  const pairs = new Map();
  for (const item of relationships) {
    if (!at.has(item.source)) continue;
    const [a, b] = [at.get(item.source), at.get(item.target)].sort((p, q) => p - q);
    const pair = pairs.get(`${a}:${b}`) ?? { a, b, documents: new Set(), families: 0, inferred: [] };
    item.records.forEach(record => { pair.documents.add(record.doc_id); pair.inferred.push(record.inferred); });
    pair.families |= 1 << bits.indexOf(item.family);
    pairs.set(`${a}:${b}`, pair);
    nodes[a][4]++; nodes[b][4]++;
  }
  const links = [...pairs.values()].map(pair => [pair.a, pair.b, pair.documents.size, pair.inferred.every(Boolean) ? 2 : pair.inferred.some(Boolean) ? 1 : 0, pair.families])
    .sort((p, q) => p[0] - q[0] || p[1] - q[1]);
  const overview = { version: 'density', columns: ['id', 'label', 'name', 'evidence_doc_count', 'link_count'], nodes,
    link_columns: ['source', 'target', 'weight', 'support', 'families'], links, owner: at.get(owner), unlinked: 0, truncated: true };
  // Low density draws the 16 heaviest links between groups: the four lightest of the ring and every off-map match are omitted.
  return { overview, relationships, owner, leads, members, offMap, weak: ring.slice(16).map(([a, b]) => `${a}~RELATED_TO~${b}`),
    names: Object.fromEntries(nodes.map(node => [node[0], { label: node[1], name: node[2] }])) };
}

const data = archive();
const ALL = data.relationships.length;
assert.equal(ALL, 4372);
const linked = new Set(data.relationships.flatMap(item => [item.source, item.target]));
assert.ok(linked.size > 8000, `${linked.size} linked entities`);

/** GET /graph/relationships over the fixture: owner, support, entity and neighbor filters and key paging. */
function page(url, version = 'archive-1') {
  const get = name => url.searchParams.get(name);
  const matches = data.relationships.filter(item => !(get('owner') === 'hide' && [item.source, item.target].includes(data.owner))
    && (!get('support') || get('support') === 'all' || (item.support_state === 'inferred') === (get('support') === 'inferred'))
    && (!get('entity') || [item.source, item.target].includes(get('entity')))
    && (!get('neighbor') || [item.source, item.target].includes(get('neighbor'))));
  const after = get('after') ?? '', limit = Number(get('limit') ?? 500);
  const rows = matches.filter(item => item.key > after).slice(0, limit);
  return { version, total: matches.length, relationships: rows, next: rows.length && rows.at(-1).key < matches.at(-1).key ? rows.at(-1).key : null,
    owner: data.owner, nodes: Object.fromEntries(rows.flatMap(item => [item.source, item.target]).filter(id => data.names[id]).map(id => [id, data.names[id]])),
    documents: { 9000: { title: 'Synthetic archive 000', date: '2026-09-01', doc_type: 'invoice' } } };
}

const browser = await chromium.launch();
const errors = [];
try {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 });
  const page1 = await context.newPage();
  page1.setDefaultTimeout(20000);
  page1.on('pageerror', error => errors.push(error.message));
  // The canvas records the text and stroked segments of its latest frame, in page pixels.
  await page1.addInitScript(() => {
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
        const point = ([x, y]) => { const p = new DOMPoint(x, y).matrixTransform(matrix); return [p.x, p.y]; };
        path.ops.forEach((op, index) => { if (op[2] && index) frame.segments.push([point(path.ops[index - 1]), point(op)]); });
      }
      return path === undefined ? stroke.call(this) : stroke.call(this, path, ...rest);
    };
  });
  const p = page1;
  const caption = () => p.getByRole('status').filter({ hasText: /^Map of the archive:/ }).textContent();
  const frame = () => p.evaluate(() => structuredClone(window.__overviewFrame));
  const settle = () => p.waitForTimeout(700);
  let version = () => 'archive-1';
  let hook = async () => {};
  await p.route('**/api/graph/overview', route => route.fulfill({ json: data.overview }));
  await p.route('**/api/graph/relationships?*', async route => {
    const url = new URL(route.request().url());
    const result = await hook(url, route);
    if (result === 'handled') return;
    await route.fulfill({ json: page(url, version(url)) });
  });
  const open = async (query = '') => {
    await p.goto(`${base}/graph?view=overview${query}`);
    await p.getByRole('img', { name: /^Map of the archive:/ }).waitFor();
    await p.waitForFunction(() => window.__overviewFrame.texts.some(text => text.size === 15));
    await settle();
  };
  /** Every row of the omitted list: shows each client page, then loads each server page. */
  async function omittedKeys() {
    const panel = p.getByRole('region', { name: 'Inspector: omitted relationships' });
    for (;;) {
      const more = panel.getByRole('button', { name: /^(Show more|Load more)/ });
      if (!(await more.count())) break;
      await more.click();
      await p.waitForTimeout(50);
      await panel.getByRole('status').waitFor({ state: 'detached' }).catch(() => {});
    }
    return panel.getByRole('list', { name: 'Omitted relationships' }).getByRole('button').evaluateAll(rows => rows.map(row => row.dataset.key));
  }

  // 1. Low density: counts distinguish loaded, drawn and omitted; the omitted list is every match without a line.
  await open();
  assert.match(await caption(), /4,372 relationships match the filters\. 1,000 loaded: [\d,]+ drawn at this density, [\d,]+ omitted\. 3,372 not loaded yet\./);
  await p.getByRole('button', { name: /^Omitted / }).click();
  const low = await omittedKeys();
  assert.equal(new Set(low).size, low.length, 'no omitted row repeats');
  assert.deepEqual(new Set(low), new Set([...data.weak, ...data.offMap]), 'omitted = matching - represented: the 4 lightest ring links and every off-map match');
  assert.match(await caption(), /All 4,372 loaded: 268 drawn at this density, 4,104 omitted\./);
  assert.equal((await p.getByRole('button', { name: /^Omitted / }).textContent()).trim(), 'Omitted 4,104');
  await p.screenshot({ path: path.join(artifacts, 'low-omitted.png') });

  // 2. Increasing density at a fixed camera keeps every group name and every drawn line end within 1 CSS pixel.
  await p.getByRole('button', { name: 'Close omitted relationships' }).click();
  await settle();
  const before = await frame();
  await p.getByRole('radio', { name: 'Full' }).click();
  await p.waitForURL(/density=full/);
  await settle();
  const after = await frame();
  const names = shot => shot.texts.filter(text => text.size === 15).map(text => [text.text, Math.round(text.x), Math.round(text.y)]);
  assert.ok(names(before).length >= 10);
  for (const [text, x, y] of names(before)) {
    const moved = names(after).find(([other]) => other === text);
    assert.ok(moved && Math.abs(moved[1] - x) <= 1 && Math.abs(moved[2] - y) <= 1, `${text} stays at ${x}, ${y}`);
  }
  const ends = shot => shot.segments.flat();
  const near = (point, list) => list.some(other => Math.abs(other[0] - point[0]) <= 1 && Math.abs(other[1] - point[1]) <= 1);
  const afterEnds = ends(after);
  assert.ok(ends(before).every(point => near(point, afterEnds)), 'every line end of the low density frame is still drawn');
  assert.equal(after.segments.length - before.segments.length, 4, 'Full adds the four omitted ring links');
  assert.match(await caption(), /All 4,372 loaded: 272 drawn at this density, 4,100 omitted\./);
  await p.getByRole('button', { name: /^Omitted / }).click();
  assert.deepEqual(new Set(await omittedKeys()), new Set(data.offMap), 'Full omits only the matches whose ends are off the map');
  await p.getByRole('button', { name: 'Close omitted relationships' }).click();

  // 3. The grouped line: its pair lists three individual relationships, and its label counts them at detail zoom.
  const [lead, member] = [data.leads[0], data.members[0][0]];
  await p.goto(`${base}/graph?view=overview&density=full&sel=${encodeURIComponent(`pair:${lead}~${member}`)}`);
  const pair = p.getByRole('region', { name: 'Inspector: relationships' });
  await pair.getByText('3 relationships match the filters.', { exact: false }).waitFor();
  assert.equal(await pair.getByRole('list', { name: 'Individual relationships' }).getByRole('listitem').count(), 3);
  // Omitted replaces the open inspector and clears the selection.
  await p.getByRole('button', { name: /^Omitted / }).click();
  await p.getByRole('region', { name: 'Inspector: omitted relationships' }).waitFor();
  assert.equal(new URL(p.url()).searchParams.get('sel'), null);
  assert.equal(await p.getByRole('button', { name: /^Omitted / }).getAttribute('aria-pressed'), 'true');
  await p.getByRole('button', { name: 'Close omitted relationships' }).click();
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('status').filter({ hasText: 'All 4,372 loaded' }).waitFor();
  await settle();
  const ring = (await frame()).texts.find(text => text.text === 'Lead 1');
  assert.ok(ring, 'the group of lead 1 is named');
  const box = await p.getByRole('img', { name: /^Map of the archive:/ }).boundingBox();
  for (let step = 0; step < 40; step++) { await p.mouse.move(box.x + ring.x + 20, box.y + ring.y + 40); await p.mouse.wheel(0, -200); await p.waitForTimeout(40); }
  await settle();
  const labels = (await frame()).texts.map(text => text.text);
  assert.ok(labels.some(text => /· 3 relationships$/.test(text)), `a grouped line names its count: ${labels.filter(text => text.includes('·')).join(' | ')}`);

  // 4. A page that fails in the middle keeps the pages before it; Retry continues without duplicates.
  let failed = false;
  hook = async (url, route) => {
    if (url.searchParams.get('after') && !failed && (await p.evaluate(() => window.__pages = (window.__pages ?? 0) + 1)) === 2) {
      failed = true;
      await route.fulfill({ status: 503, json: { detail: 'graph_unavailable' } });
      return 'handled';
    }
  };
  await open('&density=full');
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('button', { name: 'Retry loading matches' }).waitFor();
  assert.match(await caption(), /2,000 loaded: [\d,]+ drawn at this density, [\d,]+ omitted\. 2,372 not loaded yet\. Loading more matches stopped\./);
  assert.doesNotMatch(await caption(), /All /);
  await p.getByRole('button', { name: 'Retry loading matches' }).click();
  await p.getByRole('status').filter({ hasText: 'All 4,372 loaded' }).waitFor();
  await p.getByRole('button', { name: /^Omitted / }).click();
  const retried = await omittedKeys();
  assert.equal(retried.length, 4100);
  assert.equal(new Set(retried).size, 4100, 'no relationship is loaded twice');
  hook = async () => {};

  // 5. A filter change while a page is pending drops that page: the counts are of the new filters only.
  let release;
  const held = new Promise(resolve => { release = resolve; });
  hook = async (url, route) => {
    if (url.searchParams.get('support') === 'supported' && url.searchParams.get('after')) {
      await held;
      await route.fulfill({ json: page(url) });
      return 'handled';
    }
  };
  await open('&density=full&support=supported');
  assert.match(await caption(), /3,552 relationships match the filters/);
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.waitForTimeout(300);
  await p.getByRole('button', { name: 'Remove Supported only' }).click();
  // The new filters start again at their first page; the held page of the old filters is still pending.
  await p.getByRole('status').filter({ hasText: '4,372 relationships match the filters. 1,000 loaded' }).waitFor();
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('status').filter({ hasText: 'All 4,372 loaded' }).waitFor();
  release();
  await p.waitForTimeout(500);
  assert.match(await caption(), /4,372 relationships match the filters\. All 4,372 loaded: 272 drawn at this density, 4,100 omitted\./);
  hook = async () => {};

  // 6. An archive that changes during paging is loaded again from its first page; one that keeps changing never completes.
  let served = 0;
  version = () => (++served >= 3 ? 'archive-2' : 'archive-1');
  await open('&density=full');
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('status').filter({ hasText: 'All 4,372 loaded' }).waitFor();
  assert.match(await caption(), /The archive changed while matches loaded, so loading started again\./);
  served = 0;
  version = () => `archive-${++served}`;
  await open('&density=full');
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('button', { name: 'Retry loading matches' }).waitFor();
  assert.doesNotMatch(await caption(), /All [\d,]+ loaded/, 'no completion across a changing archive');
  assert.match(await caption(), /The archive kept changing while matches loaded\./);
  version = () => 'archive-1';
  // An edit that keeps the relationship keys but changes the filtered total also starts the load again.
  served = 0;
  hook = async (url, route) => {
    if (++served === 3) {
      await route.fulfill({ json: { ...page(url), total: ALL - 1 } });
      return 'handled';
    }
  };
  await open('&density=full');
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('status').filter({ hasText: 'All 4,372 loaded' }).waitFor();
  assert.match(await caption(), /The archive changed while matches loaded, so loading started again\./);
  // A last page that leaves the loaded count short of its unchanged total also starts the load again.
  let shorted = false;
  hook = async (url, route) => {
    const result = page(url);
    if (!result.next && url.searchParams.get('after') && !shorted) {
      shorted = true;
      await route.fulfill({ json: { ...result, relationships: result.relationships.slice(1) } });
      return 'handled';
    }
  };
  await open('&density=full');
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('status').filter({ hasText: 'All 4,372 loaded' }).waitFor();
  assert.ok(shorted);
  assert.match(await caption(), /The archive changed while matches loaded, so loading started again\./);
  hook = async () => {};

  // 7. Filters that hide every line on the map still reach the matches whose ends are off the map, after a failed first page too.
  let refused = false;
  hook = async (url, route) => {
    if (!refused && url.searchParams.get('support') === 'inferred') {
      refused = true;
      await route.fulfill({ status: 503, json: { detail: 'graph_unavailable' } });
      return 'handled';
    }
  };
  await p.goto(`${base}/graph?view=overview&support=inferred`);
  await p.getByText('Your filters hide every link on the map.').waitFor();
  await p.getByRole('button', { name: 'Retry loading matches' }).click();
  hook = async () => {};
  await p.getByRole('button', { name: /^Omitted / }).click();
  const inferred = data.relationships.filter(item => item.support_state === 'inferred').map(item => item.key);
  assert.equal(inferred.length, 820);
  assert.deepEqual(new Set(await omittedKeys()), new Set(inferred), 'every inferred match is in the omitted list');

  // 8. On a phone, the omitted list opens in the list's sheet, and Escape closes it.
  await p.setViewportSize({ width: 390, height: 844 });
  await p.goto(`${base}/graph?view=overview`);
  await p.getByRole('button', { name: 'Map', exact: true }).click();
  await p.getByRole('button', { name: /^Omitted / }).click();
  await p.getByRole('button', { name: 'Show as list' }).click();
  const sheet = p.getByRole('dialog').getByRole('region', { name: 'Inspector: omitted relationships' });
  await sheet.waitFor();
  await p.keyboard.press('Escape');
  await sheet.waitFor({ state: 'detached' });
  await p.unroute('**/api/graph/overview');
  await p.unroute('**/api/graph/relationships?*');
  await context.close();
} finally { await browser.close(); }

// 9. The desktop gate: 15,000 relationships on distinct pairs from the synthetic service, at 1440 x 900 and scale 1.
const gpu = process.env.UI_PERF_GPU === '1';
const perf = await chromium.launch(gpu ? { channel: 'chromium', args: ['--enable-gpu', '--ignore-gpu-blocklist', '--use-gl=angle', '--use-angle=gl-egl'] } : {});
const post = (route, body) => fetch(`${base}/api${route}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
try {
  assert.equal((await (await post('/_fixture/archive', { name: 'dense' })).json()).relationships, 15000);
  const context = await perf.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 });
  const p = await context.newPage();
  p.setDefaultTimeout(60000);
  p.on('pageerror', error => errors.push(error.message));
  await p.addInitScript(() => {
    window.__record = true;
    window.__redraws = 0;
    // Frames drawn at a camera other than the previous frame's: a gesture counts only frames that moved.
    window.__moved = 0;
    let last = '';
    const frame = window.__overviewFrame = { segments: [] };
    const { clearRect, stroke } = CanvasRenderingContext2D.prototype;
    const { moveTo, lineTo } = Path2D.prototype;
    Path2D.prototype.moveTo = function (x, y) { if (window.__record) (this.ops ??= []).push([x, y]); return moveTo.call(this, x, y); };
    Path2D.prototype.lineTo = function (x, y) { if (window.__record) (this.ops ??= []).push([x, y, true]); return lineTo.call(this, x, y); };
    CanvasRenderingContext2D.prototype.clearRect = function (...args) {
      if (this.canvas.isConnected && this.canvas.width > 600) {
        window.__redraws++;
        // d3-zoom keeps the camera on the canvas; a frame is drawn for the camera it starts with.
        const camera = this.canvas.__zoom;
        const at = camera ? `${camera.k.toFixed(5)},${camera.x.toFixed(2)},${camera.y.toFixed(2)}` : '';
        if (at !== last) { window.__moved++; last = at; }
        if (window.__record) frame.segments = [];
      }
      return clearRect.apply(this, args);
    };
    CanvasRenderingContext2D.prototype.stroke = function (path, ...rest) {
      if (window.__record && this.canvas.isConnected && path instanceof Path2D && path.ops) {
        const m = this.getTransform();
        path.ops.forEach((op, index) => {
          if (!op[2] || !index) return;
          const [a, b] = [path.ops[index - 1], op].map(([x, y]) => [x * m.a + m.e, y * m.d + m.f]);
          frame.segments.push([a, b]);
        });
      }
      return path === undefined ? stroke.call(this) : stroke.call(this, path, ...rest);
    };
  });
  const bytes = [];
  p.on('response', async response => {
    if (response.url().includes('/api/graph/relationships?')) bytes.push((await response.body()).length);
  });
  const start = Date.now();
  await p.goto(`${base}/graph?view=overview&density=full`);
  await p.getByRole('button', { name: 'Show every match' }).click();
  await p.getByRole('status').filter({ hasText: 'All 15,000 loaded: 15,000 drawn at this density, 0 omitted.' }).waitFor();
  await p.waitForFunction(() => window.__overviewFrame.segments.length >= 15000);
  const loadMs = Date.now() - start;
  await p.waitForTimeout(800);
  // Draw verification: one completed frame at the fit view strokes a segment for each of the 15,000 pairs.
  const segments = await p.evaluate(() => {
    const key = ([[ax, ay], [bx, by]]) => [ax, ay, bx, by].map(value => value.toFixed(1)).join(',');
    return { count: window.__overviewFrame.segments.length, distinct: new Set(window.__overviewFrame.segments.map(key)).size, sample: window.__overviewFrame.segments.filter((_, at) => at % 997 === 0) };
  });
  assert.equal(segments.distinct, 15000, `${segments.distinct} distinct segments of ${segments.count} drawn`);
  // Representative pixels: the midpoint of sampled segments differs from the background.
  const painted = await p.evaluate(sample => {
    const canvas = [...document.querySelectorAll('canvas')].find(element => element.width > 600);
    const context = canvas.getContext('2d');
    const background = context.getImageData(2, 2, 1, 1).data.join();
    return sample.filter(([[ax, ay], [bx, by]]) => {
      const x = Math.round((ax + bx) / 2), y = Math.round((ay + by) / 2);
      const pixels = context.getImageData(x - 1, y - 1, 3, 3).data;
      for (let at = 0; at < pixels.length; at += 4) if ([pixels[at], pixels[at + 1], pixels[at + 2], pixels[at + 3]].join() !== background) return true;
      return false;
    }).length;
  }, segments.sample);
  assert.equal(painted, segments.sample.length, `${painted} of ${segments.sample.length} sampled segment midpoints are painted`);
  // Picking: a click on a sampled segment opens a pair that the fixture joins with exactly one relationship.
  const canvasBox = await p.getByRole('img', { name: /^Map of the archive:/ }).boundingBox();
  let picked = 0;
  for (const [[ax, ay], [bx, by]] of segments.sample.filter(([[ax, ay], [bx, by]]) => Math.hypot(bx - ax, by - ay) > 40).slice(0, 4)) {
    await p.mouse.click(canvasBox.x + (ax + bx) / 2, canvasBox.y + (ay + by) / 2);
    const inspector = p.getByRole('region', { name: 'Inspector: relationships' });
    if (!(await inspector.isVisible().catch(() => false))) { await p.waitForTimeout(300); if (!(await inspector.isVisible())) continue; }
    const ends = new URL(p.url()).searchParams.get('sel').slice(5).split('~');
    const check = await (await fetch(`${base}/api/graph/relationships?${new URLSearchParams({ entity: ends[0], neighbor: ends[1], limit: '5' })}`)).json();
    assert.equal(check.total, 1, `the picked line ${ends.join(' - ')} is one fixture relationship`);
    await inspector.getByText('1 relationship matches the filters.', { exact: false }).waitFor();
    picked++;
    await inspector.getByRole('button', { name: 'Clear selection' }).click();
    await p.waitForTimeout(300);
  }
  assert.ok(picked >= 2, `${picked} picked lines match the fixture`);
  // Redraws per second while panning, then while zooming, for five seconds each, without the recorder.
  await p.evaluate(() => { window.__record = false; });
  const gesture = kind => p.evaluate(kind => new Promise(resolve => {
    const canvas = [...document.querySelectorAll('canvas')].find(element => element.width > 600);
    const { left, top, width, height } = canvas.getBoundingClientRect();
    const cx = left + width / 2, cy = top + height / 2;
    const at = (x, y) => ({ clientX: x, clientY: y, screenX: x, screenY: y, view: window, bubbles: true, cancelable: true, button: 0 });
    const start = performance.now(), first = window.__redraws, moved = window.__moved;
    if (kind === 'pan') canvas.dispatchEvent(new MouseEvent('mousedown', at(cx, cy)));
    let step = 0;
    const tick = now => {
      step++;
      if (kind === 'pan') window.dispatchEvent(new MouseEvent('mousemove', at(cx + 200 * Math.sin(step / 20), cy + 120 * Math.cos(step / 20))));
      else canvas.dispatchEvent(new WheelEvent('wheel', { ...at(cx, cy), deltaY: Math.floor(step / 30) % 2 ? 40 : -40 }));
      if (now - start < 5000) return requestAnimationFrame(tick);
      if (kind === 'pan') window.dispatchEvent(new MouseEvent('mouseup', at(cx, cy)));
      resolve({ redraws: window.__redraws - first, moved: window.__moved - moved, ms: now - start });
    };
    requestAnimationFrame(tick);
  }), kind);
  const rates = {};
  for (const kind of ['pan', 'zoom']) {
    await p.getByRole('button', { name: 'Fit view' }).click();
    await p.waitForTimeout(800);
    const { moved, ms } = await gesture(kind);
    // Only frames at a new camera position count; a redraw without movement does not.
    rates[kind] = Math.round(moved * 10000 / ms) / 10;
  }
  const renderer = await p.evaluate(() => {
    const gl = document.createElement('canvas').getContext('webgl');
    const info = gl?.getExtension('WEBGL_debug_renderer_info');
    return info ? gl.getParameter(info.UNMASKED_RENDERER_WEBGL) : 'unknown';
  });
  const report = { fixture: '15,000 entity relationships on distinct pairs, 7,500 entities', viewport: '1440x900', deviceScaleFactor: 1,
    browser: `Chromium ${perf.version()}`, renderer, loadMs, pages: bytes.length, pageBytes: bytes, totalBytes: bytes.reduce((sum, value) => sum + value, 0),
    maxPageBytes: Math.max(...bytes), segments: segments.distinct, painted: `${painted}/${segments.sample.length}`, picked, redrawsPerSecond: rates };
  console.log(`overview density gate: ${JSON.stringify(report)}`);
  await writeFile(path.join(artifacts, 'density-gate.json'), `${JSON.stringify(report, null, 2)}\n`);
  if (gate) {
    assert.ok(loadMs <= 10000, `full-density load ${loadMs} ms`);
    assert.ok(report.maxPageBytes <= 1.5e6, `largest page ${report.maxPageBytes} bytes`);
    assert.ok(rates.pan >= 30 && rates.zoom >= 30, `redraws per second: pan ${rates.pan}, zoom ${rates.zoom}`);
  }
  await context.close();
} finally {
  await post('/_fixture/archive', { name: 'default' }).catch(() => {});
  await perf.close();
}
assert.deepEqual(errors, []);
console.log('Graph overview density browser checks passed');
