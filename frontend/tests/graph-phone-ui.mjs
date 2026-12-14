/** The focus canvas in the phone Graph tab at 390 x 844 and its accessible alternative: name, keyboard zoom, bottom sheet, no overlaps. */
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE || 'playwright');
const base = process.env.UI_TEST_BASE_URL || 'http://127.0.0.1:3002';
assert.ok(['127.0.0.1', 'localhost'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-phone-ui');
await mkdir(artifacts, { recursive: true });
const browser = await chromium.launch({ headless: true });
const context = await browser.newContext({ viewport: { width: 390, height: 844 }, hasTouch: true });
const errors = [];

// Each frame of the visible canvas, in screen pixels: the ink box of each text, and the center of each filled
// shape (nodes and pills fill a Path2D with the context moved to their center).
await context.addInitScript(() => {
  window.__frame = [];
  window.__shapes = [];
  const proto = CanvasRenderingContext2D.prototype;
  const screen = (ctx, x, y) => {
    const point = new DOMPoint(x, y).matrixTransform(ctx.getTransform());
    return { x: point.x / devicePixelRatio, y: point.y / devicePixelRatio };
  };
  const clearRect = proto.clearRect;
  proto.clearRect = function (...args) {
    if (this.canvas.isConnected) { window.__frame = []; window.__shapes = []; }
    return clearRect.apply(this, args);
  };
  const fill = proto.fill;
  proto.fill = function (...args) {
    if (this.canvas.isConnected && args[0] instanceof Path2D) window.__shapes.push(screen(this, 0, 0));
    return fill.apply(this, args);
  };
  const fillText = proto.fillText;
  proto.fillText = function (text, x, y, ...rest) {
    if (this.canvas.isConnected) {
      const ink = this.measureText(text);
      const [a, b] = [screen(this, x - ink.actualBoundingBoxLeft, y - ink.actualBoundingBoxAscent),
        screen(this, x + ink.actualBoundingBoxRight, y + ink.actualBoundingBoxDescent)];
      window.__frame.push([text, { ...screen(this, 0, 0), box: { left: a.x, top: a.y, right: b.x, bottom: b.y } }]);
    }
    return fillText.call(this, text, x, y, ...rest);
  };
});

const zoomOf = page => page.locator('canvas').first().evaluate(element => element.__zoom.k);
async function open(page, url) {
  await page.goto(url);
  await page.locator('canvas').first().waitFor({ state: 'visible' });
  await page.waitForFunction(() => {
    const zoom = document.querySelector('canvas')?.__zoom;
    if (!zoom || zoom.k === 1 || !window.__frame.length) return false;
    const signature = JSON.stringify([zoom, window.__frame.length]);
    if (window.__still?.signature !== signature) window.__still = { signature, since: Date.now() };
    return Date.now() - window.__still.since > 300;
  });
  return page.evaluate(() => ({ frame: window.__frame, shapes: window.__shapes }));
}
const hits = (a, b) => a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top;
const pillBox = at => ({ left: at.x - (at.box.right - at.box.left) / 2 - 12, right: at.x + (at.box.right - at.box.left) / 2 + 12,
  top: at.y - 14, bottom: at.y + 14 });
// A node is at most 18 px in radius; its 3 px ring and halo stay within 20 px.
const nodeBox = at => ({ left: at.x - 20, right: at.x + 20, top: at.y - 20, bottom: at.y + 20 });

try {
  const page = await context.newPage();
  page.on('pageerror', error => errors.push(error.message));
  const marker = await context.request.get(`${base}/api/_fixture`);
  assert.equal((await marker.json()).fixture, 'paperless-accuracy-ui-v1');

  // The canvas is an image named by its summary.
  const { frame, shapes } = await open(page, `${base}/graph?focus=nb-rowan&tab=graph`);
  await page.screenshot({ path: path.join(artifacts, 'graph-phone-hub.png') });
  await page.getByRole('img', { name: 'Neighborhood of Rowan Vale: 105 links in 9 families, 1 inferred; 13 links between neighbors', exact: true }).waitFor();

  // At the fit zoom on a hub, pills clear the nodes and each other and stay inside the canvas; labels never overlap.
  const canvas = await page.locator('canvas').first().boundingBox();
  const pillsClear = (items, shapes, area) => {
    const pills = items.filter(([text]) => /^\+\d+/.test(text));
    assert.equal(pills.length, 9, `One pill per family: ${pills.map(([text]) => text)}`);
    const centers = new Set(pills.map(([, at]) => `${Math.round(at.x)},${Math.round(at.y)}`));
    const nodes = shapes.filter(at => !centers.has(`${Math.round(at.x)},${Math.round(at.y)}`));
    for (const [index, [text, at]] of pills.entries()) {
      const box = pillBox(at);
      assert.ok(box.left >= 0 && box.right <= area.width && box.top >= 0 && box.bottom <= area.height,
        `${text} is inside the ${area.width} x ${area.height} canvas: ${JSON.stringify(box)}`);
      assert.deepEqual(nodes.filter(node => hits(box, nodeBox(node))), [], `${text} covers no node`);
      for (const [other, at2] of pills.slice(index + 1)) assert.ok(!hits(box, pillBox(at2)), `${text} and ${other} do not overlap`);
    }
    return nodes;
  };
  const nodes = pillsClear(frame, shapes, canvas);
  // Labels never overlap one another or a pill, at the fit zoom and zoomed out, where the ring is crowded.
  const labelsClear = items => {
    const labels = items.filter(([text]) => !/^\+\d+/.test(text));
    const pillBoxes = items.filter(([text]) => /^\+\d+/.test(text)).map(([, at]) => pillBox(at));
    for (const [i, [text, at]] of labels.entries()) {
      for (const [other, at2] of labels.slice(i + 1)) assert.ok(!hits(at.box, at2.box), `Labels ${text} and ${other} do not overlap`);
      assert.ok(!pillBoxes.some(box => hits(at.box, box)), `Label ${text} covers no pill`);
    }
    return labels.length;
  };
  assert.ok(labelsClear(frame) >= 8, 'At least 8 labels at the fit zoom');

  // No node, pill or label lies under the cross-link switch or the zoom buttons.
  const familyKey = page.getByRole('button', { name: /Family key/ });
  for (const control of [familyKey, page.getByRole('button', { name: 'Links between neighbors', exact: true }), page.getByRole('group', { name: 'Zoom', exact: true })]) {
    const at = await control.boundingBox();
    const area = { left: at.x - canvas.x, right: at.x + at.width - canvas.x, top: at.y - canvas.y, bottom: at.y + at.height - canvas.y };
    const under = [...nodes.filter(node => hits(area, nodeBox(node))).map(node => `node at ${node.x},${node.y}`),
      ...frame.filter(([, item]) => hits(area, item.box)).map(([text]) => text)];
    assert.deepEqual(under, [], 'Nothing lies under the canvas controls');
  }

  // Zoom in, Zoom out and Fit view work from the keyboard.
  const fitted = await zoomOf(page);
  await page.getByRole('button', { name: 'Zoom in', exact: true }).focus();
  await page.keyboard.press('Enter');
  await page.waitForTimeout(500);
  assert.ok(Math.abs(await zoomOf(page) - fitted * 1.5) < 1e-6, 'Enter on Zoom in zooms in by 1.5');
  await page.keyboard.press('Tab');
  await page.keyboard.press('Space');
  await page.keyboard.press('Space');
  await page.waitForTimeout(500);
  assert.ok(Math.abs(await zoomOf(page) - fitted / 1.5) < 1e-6, 'Tab, then Space twice on Zoom out zooms out twice');
  labelsClear(await page.evaluate(() => window.__frame));
  await page.keyboard.press('Tab');
  await page.keyboard.press('Enter');
  await page.waitForTimeout(500);
  assert.ok(Math.abs(await zoomOf(page) - fitted) < 1e-6, 'Enter on Fit view returns to the fit zoom');

  // Selecting a node opens the inspector as a bottom sheet with a 300 px peek; the node stays visible above it.
  await page.waitForTimeout(900);
  const label = async name => (await page.evaluate(() => window.__frame)).find(([text]) => text === name)[1];
  const juniper = await label('Juniper Okafor');
  await page.mouse.click(canvas.x + juniper.x, canvas.y + juniper.y);
  const sheet = page.getByRole('complementary', { name: 'Evidence inspector' });
  await sheet.getByRole('heading', { name: 'Juniper Okafor' }).waitFor();
  await page.waitForTimeout(300);
  const visible = async () => {
    const node = await label('Juniper Okafor');
    const area = await page.locator('canvas').first().boundingBox();
    const panel = await sheet.boundingBox();
    assert.ok(area.y + area.height <= panel.y + 1, 'The canvas ends where the sheet starts');
    assert.ok(node.y > 0 && node.y < area.height && node.x > 0 && node.x < area.width,
      `The selected node stays above the sheet: ${node.x},${node.y} in ${area.width} x ${area.height}`);
    return panel;
  };
  assert.equal(Math.round((await visible()).height), 300, 'The sheet peeks 300 px');
  await page.screenshot({ path: path.join(artifacts, 'graph-phone-sheet.png') });
  // Fit view with the sheet open fits the shorter canvas without crowding the pills.
  await page.getByRole('button', { name: 'Fit view', exact: true }).click();
  await page.waitForTimeout(500);
  pillsClear(...await page.evaluate(() => [window.__frame, window.__shapes]), await page.locator('canvas').first().boundingBox());
  const handle = page.getByRole('button', { name: 'Expand inspector', exact: true });
  assert.equal(await handle.getAttribute('aria-expanded'), 'false');
  await handle.click();
  await page.getByRole('button', { name: 'Collapse inspector', exact: true }).waitFor();
  await page.waitForTimeout(300);
  assert.ok((await visible()).height > 400, 'The expanded sheet is taller than its peek');
  await page.screenshot({ path: path.join(artifacts, 'graph-phone-sheet-expanded.png') });
  await page.getByRole('button', { name: 'Collapse inspector', exact: true }).click();
  assert.equal(Math.round((await visible()).height), 300, 'Collapsing returns to the peek');
  // A sheet closed while expanded reopens at its peek.
  await page.getByRole('button', { name: 'Expand inspector', exact: true }).click();
  await sheet.getByRole('button', { name: 'Clear selection', exact: true }).click();
  await page.getByRole('button', { name: 'Fit view', exact: true }).click();
  await page.waitForTimeout(900);
  const again = await label('Juniper Okafor');
  const area = await page.locator('canvas').first().boundingBox();
  await page.mouse.click(area.x + again.x, area.y + again.y);
  await sheet.getByRole('heading', { name: 'Juniper Okafor' }).waitFor();
  await page.waitForTimeout(300);
  assert.equal(Math.round((await visible()).height), 300, 'A reopened sheet starts at its peek');

  // A visible name is also a target. The name here is far enough above the symbol
  // that a click on its ink cannot hit the circle.
  await open(page, `${base}/graph?focus=nb-rowan&tab=graph`);
  const named = await label('Juniper Okafor');
  const point = { x: (named.box.left + named.box.right) / 2, y: (named.box.top + named.box.bottom) / 2 };
  assert.ok(Math.hypot(named.x - point.x, named.y - point.y) > 20);
  await page.mouse.move(canvas.x + point.x, canvas.y + point.y);
  await page.waitForTimeout(900);
  await page.mouse.click(canvas.x + point.x, canvas.y + point.y);
  await sheet.getByRole('heading', { name: 'Juniper Okafor' }).waitFor();

  // Touch targets let a finger miss the ink without selecting a different entity.
  const hubUrl = `${base}/graph?focus=nb-rowan&tab=graph`;
  await open(page, hubUrl);
  const person = await label('Juniper Okafor');
  await page.touchscreen.tap(canvas.x + person.x + 17, canvas.y + person.y);
  await sheet.getByRole('heading', { name: 'Juniper Okafor' }).waitFor();
  await open(page, hubUrl);
  const family = await label('+23');
  await page.touchscreen.tap(canvas.x + family.x, canvas.y + family.y - 20);
  await sheet.getByRole('heading', { name: 'Parties and roles' }).waitFor();
  await sheet.getByRole('button', { name: 'Clear selection', exact: true }).tap();
  await familyKey.tap();
  const keyDialog = page.getByRole('dialog', { name: 'Family key' });
  await keyDialog.getByText(/up to 2 neighbors per family/).waitFor();
  await page.screenshot({ path: path.join(artifacts, 'family-key.png'), animations: 'disabled' });
  await keyDialog.getByRole('button', { name: /Money and accounts/ }).tap();
  await sheet.getByRole('heading', { name: 'Money and accounts' }).waitFor();
  await sheet.getByRole('button', { name: /^Add [0-9]+ to the canvas$/ }).tap();
  await sheet.getByRole('button', { name: 'Clear selection', exact: true }).tap();
  await familyKey.tap();
  await keyDialog.getByRole('button', { name: 'Collapse families', exact: true }).tap();
  await familyKey.getByText('18 of 105 links', { exact: true }).waitFor();

  // The compact switch and the zoom controls have a row outside the canvas.
  // Even a panned or expanded branch cannot slide under their touch targets.
  const crossLinks = page.getByRole('button', { name: 'Cross-links', exact: true });
  const compactControls = async () => {
    const plot = await page.locator('canvas').first().boundingBox();
    const controls = [crossLinks, page.getByRole('group', { name: 'Zoom', exact: true })];
    if (await familyKey.isVisible()) controls.unshift(familyKey);
    let end = plot.x;
    for (const control of controls) {
      const box = await control.boundingBox();
      assert.ok(box.y >= plot.y + plot.height && box.height >= 44, 'The controls clear the graph');
      assert.ok(box.x >= end && box.x + box.width <= plot.x + plot.width, 'The controls have separate targets');
      end = box.x + box.width;
    }
  };

  // Small phones keep a usable preview. Turning the phone replaces the bottom
  // sheet with a scrollable column, including when the sheet was expanded.
  await page.setViewportSize({ width: 320, height: 568 });
  const branch = await open(page, `${base}/graph?focus=ex-policy&view=explore&x=ex-car,ex-loan`);
  const policy = branch.frame.filter(([text]) => /Policy|KT-9030|\(auto\)/.test(text));
  assert.equal(policy.map(([text]) => text).join(' '), 'Policy KT-9030 (auto)');
  for (const [text, at] of policy) {
    assert.ok(!branch.shapes.some(p => hits(at.box, { left: p.x - 6, right: p.x + 6, top: p.y - 6, bottom: p.y + 6 })),
      `${text} leaves neighboring symbols visible on the expanded branch`);
  }
  await open(page, hubUrl);
  await compactControls();
  await page.screenshot({ path: path.join(artifacts, 'graph-phone-small.png') });
  const selectedUrl = `${hubUrl}&sel=nb-parties-1`;
  await open(page, selectedUrl);
  const peek = await visible();
  const preview = await page.locator('canvas').first().boundingBox();
  assert.ok(preview.height >= 125, 'The peek reserves room for the graph');
  await compactControls();
  labelsClear(await page.evaluate(() => window.__frame));
  const root = await label('Rowan Vale');
  assert.ok(root.y >= 16 && root.y + 16 <= preview.height, 'The branch includes the focus entity');
  assert.equal(await crossLinks.getAttribute('aria-pressed'), 'true');
  await crossLinks.tap();
  await page.waitForURL(url => url.searchParams.get('cross') === '0');
  assert.equal(await crossLinks.getAttribute('aria-pressed'), 'false');
  await crossLinks.tap();
  await page.waitForURL(url => !url.searchParams.has('cross'));
  assert.equal(await crossLinks.getAttribute('aria-pressed'), 'true');
  const tabs = await page.getByRole('navigation', { name: 'Phone' }).locator('span').evaluateAll(elements =>
    elements.map(element => element.getBoundingClientRect().toJSON()));
  for (let i = 1; i < tabs.length; i++) assert.ok(tabs[i].left > tabs[i - 1].right, 'Phone navigation labels are separate');
  await handle.click();
  await page.waitForTimeout(300);
  assert.ok((await visible()).height > peek.height, 'Expanding the sheet leaves more room for evidence');
  await page.setViewportSize({ width: 568, height: 320 });
  await page.getByRole('button', { name: 'Fit view', exact: true }).waitFor();
  await page.waitForTimeout(300);
  const column = await sheet.boundingBox();
  const map = await page.locator('canvas').first().boundingBox();
  const workspace = await page.getByRole('region', { name: 'Graph workspace' }).boundingBox();
  assert.ok(workspace.height > 190 && map.height >= 160 && map.width > 240 && map.x + map.width <= column.x + 1,
    'Evidence sits beside the landscape graph and controls');
  await compactControls();
  assert.equal(await sheet.getByRole('button', { name: /^(Expand|Collapse) inspector/ }).count(), 0);
  await sheet.getByRole('button', { name: 'Clear selection', exact: true }).click();
  await sheet.waitFor({ state: 'hidden' });
  await page.waitForFunction(() => document.querySelector('canvas')?.getBoundingClientRect().width > 450);
  await page.screenshot({ path: path.join(artifacts, 'graph-phone-landscape.png') });

  await page.setViewportSize({ width: 667, height: 375 });
  await open(page, selectedUrl);
  await compactControls();
  const group = pillBox(await label('+23'));
  const landscape = await page.locator('canvas').first().boundingBox();
  assert.ok(group.top >= 0 && group.right <= landscape.width, 'The selected family count is visible');
  await page.touchscreen.tap(landscape.x + (group.left + group.right) / 2, landscape.y + (group.top + group.bottom) / 2);
  await sheet.getByRole('heading', { name: 'Parties and roles' }).waitFor();

  assert.deepEqual(errors, []);
  console.log('PASS graph_phone canvas name, keyboard zoom, touch, compact controls, inspector and family counts');
} finally {
  await browser.close();
}
