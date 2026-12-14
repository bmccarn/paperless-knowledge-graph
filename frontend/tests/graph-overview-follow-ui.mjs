/** Overview: groups stay put through a selection, unrelated lines fade, zoom names lines, and links are followed in place. */
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ['localhost', '127.0.0.1'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-overview-follow-ui');
await mkdir(artifacts, { recursive: true });

const FAMILY = /^(Parties and roles|Money and accounts|Coverage and obligations|Health|Service and government|Places|Time|Document links|Loose association|Other)( \+\d+)?$/;
// Every family but document links, which the fixture never uses: a filter in the URL that leaves the map as it is.
const FILTER = 'fam=parties,money,coverage,health,service,places,time,loose,other';

const browser = await chromium.launch();
const errors = [];
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  page.setDefaultTimeout(15000);
  page.on('pageerror', error => errors.push(error.message));
  // The canvas records the text and the stroked lines of its latest frame, in page pixels: each line's end points,
  // opacity, color and dash, in page coordinates. A frame draws in one task, so a read between tasks sees a whole frame.
  await page.addInitScript(() => {
    const frame = window.__overviewFrame = { texts: [], strokes: [] };
    const { clearRect, fillText, stroke } = CanvasRenderingContext2D.prototype;
    const { moveTo, lineTo } = Path2D.prototype;
    Path2D.prototype.moveTo = function (x, y) { (this.ops ??= []).push(['M', x, y]); return moveTo.call(this, x, y); };
    Path2D.prototype.lineTo = function (x, y) { (this.ops ??= []).push(['L', x, y]); return lineTo.call(this, x, y); };
    CanvasRenderingContext2D.prototype.clearRect = function (...args) {
      if (this.canvas.isConnected) { frame.texts = []; frame.strokes = []; }
      return clearRect.apply(this, args);
    };
    CanvasRenderingContext2D.prototype.fillText = function (text, x, y, ...rest) {
      const scale = this.getTransform().a / devicePixelRatio;
      const at = new DOMPoint(x, y).matrixTransform(this.getTransform());
      const { left, top } = this.canvas.getBoundingClientRect();
      frame.texts.push({ text, size: Math.round(Number(/(\d+)px/.exec(this.font)[1]) * scale), x: left + at.x / devicePixelRatio, y: top + at.y / devicePixelRatio,
        width: this.measureText(text).width * scale });
      return fillText.call(this, text, x, y, ...rest);
    };
    CanvasRenderingContext2D.prototype.stroke = function (path, ...rest) {
      if (this.canvas.isConnected && path instanceof Path2D && path.ops) {
        const matrix = this.getTransform();
        const { left, top } = this.canvas.getBoundingClientRect();
        const at = ([, x, y]) => { const p = new DOMPoint(x, y).matrixTransform(matrix); return [left + p.x / devicePixelRatio, top + p.y / devicePixelRatio]; };
        const segments = [];
        path.ops.forEach((op, index) => { if (op[0] === 'L' && index) segments.push([at(path.ops[index - 1]), at(op)]); });
        frame.strokes.push({ alpha: this.globalAlpha, color: String(this.strokeStyle), dash: this.getLineDash().join(','), segments });
      }
      return path === undefined ? stroke.call(this) : stroke.call(this, path, ...rest);
    };
  });
  const canvas = page.getByRole('img', { name: /^Map of the archive:/ });
  const frame = () => page.evaluate(() => structuredClone(window.__overviewFrame));
  // Layout settles within a few frames; zoom moves take 300 ms.
  const settle = () => page.waitForTimeout(600);
  const points = strokes => strokes.flatMap(stroke => stroke.segments.flat());
  /** Every line end of `before` that is still inside the canvas is drawn within 1 CSS pixel in `after`. */
  async function anchored(before, after, what) {
    const { moved, inside } = await compare(before, after);
    assert.ok(inside.length > 20, `${what}: ${inside.length} line ends to compare`);
    assert.deepEqual(moved.slice(0, 3), [], `${what}: ${moved.length} of ${inside.length} line ends moved`);
  }
  async function compare(before, after) {
    const box = await canvas.boundingBox();
    const inside = points(before.strokes).filter(([x, y]) => x > box.x + 2 && x < box.x + box.width - 2 && y > box.y + 2 && y < box.y + box.height - 2);
    return { inside, moved: inside.filter(([x, y]) => !points(after.strokes).some(([u, v]) => Math.abs(u - x) <= 1 && Math.abs(v - y) <= 1)) };
  }
  const same = (p, q) => JSON.stringify(p.strokes.map(stroke => ({ ...stroke, segments: stroke.segments.map(s => s.flat().map(v => v.toFixed(2))) })))
    === JSON.stringify(q.strokes.map(stroke => ({ ...stroke, segments: stroke.segments.map(s => s.flat().map(v => v.toFixed(2))) })));

  await page.goto(`${base}/graph?view=overview&${FILTER}`);
  await canvas.waitFor();
  await page.waitForFunction(() => window.__overviewFrame.texts.some(text => text.size === 15));
  await settle();

  // 1. A group selected on the map and cleared: the inspector opens beside the map, and no group moves.
  const fit = await frame();
  assert.ok(fit.strokes.every(stroke => stroke.alpha === 1), 'nothing fades without a selection');
  assert.ok(!fit.texts.some(text => FAMILY.test(text.text)), 'the fit view names no lines');
  // The group's name on the map selects it; "Show as list" would draw a new map.
  const name = fit.texts.find(text => text.text === 'Harbor Mutual Insurance' && text.size === 15);
  await page.mouse.click(name.x + name.width / 2, name.y);
  await page.waitForURL(url => url.searchParams.get('sel') === 'grp:nb-money-0');
  await settle();
  const group = await frame();
  await anchored(fit, group, 'selecting a group');
  assert.ok(group.strokes.some(stroke => stroke.alpha < 0.5) && group.strokes.some(stroke => stroke.alpha === 1), 'the group\'s lines stay and the rest fade');
  await page.getByRole('region', { name: 'Inspector: group' }).getByRole('button', { name: 'Clear selection' }).click();
  await page.waitForURL(url => !url.searchParams.has('sel'));
  await settle();
  const cleared = await frame();
  await anchored(fit, cleared, 'clearing a group');
  assert.ok(same(fit, cleared), 'clearing the selection restores the lines as they were');

  // 2. Zoomed into a named group, the map names more entities and its lines.
  await page.getByRole('button', { name: 'Show as list' }).click();
  await page.getByRole('table', { name: 'Groups of the archive' }).getByRole('button', { name: 'Harbor Mutual Insurance', exact: true }).click();
  await page.getByRole('button', { name: 'Show as list' }).click();
  const panel = page.getByRole('region', { name: 'Inspector: group' });
  await panel.getByRole('button', { name: /^Vehicle 1014/ }).click();
  await page.getByRole('region', { name: 'Inspector: entity' }).getByRole('heading', { name: 'Vehicle 1014' }).waitFor();
  await settle();
  await page.getByRole('region', { name: 'Inspector: entity' }).getByRole('button', { name: 'Clear selection' }).click();
  await page.waitForURL(url => !url.searchParams.has('sel'));
  await settle();
  const zoomed = await frame();
  const names = zoomed.texts.filter(text => text.size === 12 && !FAMILY.test(text.text)).map(text => text.text);
  assert.ok(names.length > 5 && names.some(name => !fit.texts.some(text => text.text === name)), `zoom names entities: ${names.slice(0, 8).join(', ')}`);
  assert.ok(zoomed.texts.some(text => FAMILY.test(text.text)), `zoom names lines: ${zoomed.texts.map(text => text.text).slice(0, 20).join(', ')}`);
  await page.screenshot({ path: path.join(artifacts, 'zoomed-1440.png') });

  // 3. An entity clicked on the map: its lines stay, the others fade, and no line end moves.
  const box = await canvas.boundingBox();
  const ends = new Map();
  for (const [x, y] of points(zoomed.strokes))
    if (x > box.x + 60 && x < box.x + box.width - 440 && y > box.y + 60 && y < box.y + box.height - 60) {
      const key = `${Math.round(x)},${Math.round(y)}`;
      ends.set(key, (ends.get(key) ?? 0) + 1);
    }
  // The line end shared by the most lines: a hub on screen, clear of where the inspector opens.
  const [hub, hubY] = [...ends].sort((p, q) => q[1] - p[1])[0][0].split(',').map(Number);
  // force-graph finds the entity under the pointer on a later frame, so the pointer rests before the click.
  await page.mouse.move(hub, hubY);
  await page.waitForTimeout(300);
  await page.mouse.down();
  await page.mouse.up();
  await page.waitForURL(url => url.searchParams.has('sel') && !url.searchParams.get('sel').startsWith('grp:'));
  const entity = page.getByRole('region', { name: 'Inspector: entity' });
  await entity.getByRole('heading').first().waitFor();
  await settle();
  const selected = await frame();
  await anchored(zoomed, selected, 'selecting an entity');
  const touches = segment => segment.some(([x, y]) => Math.abs(x - hub) <= 2 && Math.abs(y - hubY) <= 2);
  const kept = selected.strokes.filter(stroke => stroke.segments.some(touches));
  assert.ok(kept.length && kept.every(stroke => stroke.alpha === 1 && stroke.segments.every(touches)), 'the selected entity\'s lines are drawn at full strength');
  assert.ok(selected.strokes.some(stroke => stroke.alpha < 0.5 && stroke.segments.length), 'unrelated lines fade');
  assert.ok(selected.texts.filter(text => FAMILY.test(text.text)).length <= kept.reduce((sum, stroke) => sum + stroke.segments.length, 0), 'only the selected entity\'s lines are named');
  await page.screenshot({ path: path.join(artifacts, 'entity-1440.png') });
  // A pair opened from the entity's relationships: only their line stays, and no line end moves.
  const full = shot => shot.strokes.filter(stroke => stroke.alpha === 1).flatMap(stroke => stroke.segments);
  await entity.getByRole('list', { name: 'Relationships by neighbor' }).getByRole('button').first().click();
  await page.waitForURL(url => url.searchParams.get('sel')?.startsWith('pair:'));
  await page.getByRole('region', { name: 'Inspector: relationships' }).getByRole('listitem').first().waitFor();
  await settle();
  const paired = await frame();
  await anchored(zoomed, paired, 'selecting a pair');
  assert.equal(full(paired).length, 1, 'only the pair\'s line stays at full strength');
  assert.ok(full(paired).every(touches), 'the full-strength line is the selected entity\'s');
  const pairUrl = page.url();
  // The pair's first name follows back to the selected entity, in place.
  await page.getByRole('region', { name: 'Inspector: relationships' }).getByRole('heading').getByRole('button').first().click();
  await page.waitForURL(url => url.searchParams.get('sel') === new URL(pairUrl).searchParams.get('sel').slice(5).split('~')[0]);
  await settle();
  await anchored(zoomed, await frame(), 'following the pair back to its entity');
  await entity.getByRole('button', { name: 'Clear selection' }).click();
  await page.waitForURL(url => !url.searchParams.has('sel'));
  await settle();
  assert.ok(same(zoomed, await frame()), 'clearing the entity restores the lines as they were');

  // 4. By keyboard, from the list: a group, an entity, its links and a link; its other end is followed after step 5.
  await page.getByRole('button', { name: 'Show as list' }).click();
  await page.getByRole('table', { name: 'Groups of the archive' }).getByRole('button', { name: 'Harbor Mutual Insurance', exact: true }).focus();
  await page.keyboard.press('Enter');
  await panel.getByRole('button', { name: /^Vehicle 1014/ }).focus();
  await page.keyboard.press('Enter');
  const links = entity.getByRole('list', { name: 'Links of Vehicle 1014' }).getByRole('button');
  await links.first().waitFor();
  assert.match(await links.first().innerText(), /Harbor Mutual Insurance[\s\S]*Covers/);
  await links.first().focus();
  await page.keyboard.press('Enter');
  const link = page.getByRole('region', { name: 'Inspector: link' });
  await link.getByRole('heading', { name: /Harbor Mutual Insurance\s+covers\s+Vehicle 1014|Vehicle 1014\s+covers\s+Harbor Mutual Insurance/ }).waitFor();
  assert.ok(new URL(page.url()).searchParams.get('sel').includes('~COVERS~'));
  await link.getByRole('article').first().waitFor();

  // 5. A link's source document, then Back: the same map position, selection and filters.
  await page.getByRole('button', { name: 'Show as list' }).click();
  await link.getByRole('article').first().waitFor();
  // Leaving the list drew a new map at the fit view; a camera of its own shows that Back restores it.
  const left = await frame();
  for (let at = 0; at < 2; at++) await page.getByRole('button', { name: 'Zoom in' }).click();
  await page.mouse.move(700, 500);
  await page.mouse.down();
  await page.mouse.move(640, 460, { steps: 5 });
  await page.mouse.up();
  await settle();
  const before = await frame();
  assert.ok((await compare(left, before)).moved.length > 100, 'the camera moved from the fit view');
  const source = page.url();
  await link.getByRole('link', { name: /^Open document/ }).first().click();
  await page.waitForURL(url => url.pathname.startsWith('/documents/'));
  await page.goBack();
  await page.waitForURL(source);
  await link.getByRole('article').first().waitFor();
  await canvas.waitFor();
  await settle();
  const back = await frame();
  await anchored(before, back, 'Back from a source');
  assert.equal(new URL(page.url()).searchParams.get('fam'), FILTER.slice(4), 'Back keeps the filters');
  // A fresh entry fits the map again.
  await page.goto(source);
  await canvas.waitFor();
  await link.getByRole('article').first().waitFor();
  await settle();
  assert.ok((await compare(before, await frame())).moved.length > 100, 'a fresh entry fits the map instead');

  // A selected link whose details fail to load keeps its inspector, with Retry and Clear selection.
  let failing = true;
  await page.route('**/api/graph/node/**', route => (failing ? route.fulfill({ status: 503, json: { detail: 'Neo4j is down' } }) : route.fallback()));
  await page.reload();
  await link.getByText('This link did not load.').waitFor();
  failing = false;
  await link.getByRole('button', { name: 'Retry' }).click();
  await link.getByRole('article').first().waitFor();
  await page.unroute('**/api/graph/node/**');

  // Following the link's other end, by keyboard.
  await link.getByRole('button', { name: 'Harbor Mutual Insurance', exact: true }).focus();
  await page.keyboard.press('Enter');
  await page.waitForURL(url => url.searchParams.get('sel') === 'nb-money-0');
  assert.equal(new URL(page.url()).searchParams.get('view'), 'overview', 'following a link keeps the archive map');
  await entity.getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();
  // The inspector lists only the drawn links of the fixture's summary, whose only link for Harbor Mutual Insurance is to the owner.
  await entity.getByRole('list', { name: 'Links of Harbor Mutual Insurance' }).getByText('Rowan Vale').waitFor();
  await page.goto(`${base}/graph?view=overview&owner=hide&sel=nb-money-0`);
  await entity.getByText('No links to other entities.', { exact: true }).waitFor();

  // A fresh entry on a pair highlights its line and fades the others.
  await page.goto(pairUrl);
  await page.getByRole('region', { name: 'Inspector: relationships' }).getByRole('listitem').first().waitFor();
  await canvas.waitFor();
  await settle();
  const reloaded = await frame();
  assert.equal(full(reloaded).length, 1, 'a fresh entry on a pair keeps only its line at full strength');
  assert.ok(reloaded.strokes.some(stroke => stroke.alpha < 0.5 && stroke.segments.length), 'a fresh entry on a pair fades the other lines');
  await page.screenshot({ path: path.join(artifacts, 'pair-1440.png') });

  // 6. Explicit links to the other views still open them.
  await page.goto(`${base}/graph?view=overview&sel=grp:nb-money-0`);
  await panel.getByRole('button', { name: 'Open Harbor Mutual Insurance in Focus' }).click();
  await page.waitForURL(url => url.searchParams.get('focus') === 'nb-money-0' && !url.searchParams.has('view'));
  await page.getByRole('region', { name: 'Inspector: Harbor Mutual Insurance' }).waitFor();
  await page.goBack();
  await page.waitForURL(url => url.searchParams.get('view') === 'overview');
  await panel.getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();

  // Search must do more than add a focus to the URL. It selects and locates
  // a visible match and opens a hidden match in its own neighborhood.
  const search = page.getByRole('combobox', { name: 'Search entities' });
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await page.goto(`${base}/graph?view=overview`);
    if (width === 390) await page.getByRole('list', { name: 'Groups' }).waitFor();
    else await canvas.waitFor();
    await search.fill('Harbor Mutual Insurance');
    await page.getByRole('option', { name: /Harbor Mutual Insurance/ }).first().waitFor();
    await search.press('Enter');
    await page.waitForURL(url => url.searchParams.has('focus'));
    const result = new URL(page.url()).searchParams;
    assert.equal(result.get('sel'), 'nb-money-0');
    assert.equal(result.get('view'), 'overview');
    await page.getByRole('region', { name: 'Inspector: entity' }).getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();
    if (width === 1440) {
      await settle();
      assert.ok((await frame()).texts.some(text => text.text === 'Harbor Mutual Insurance' && text.size !== 15), 'search zooms to the entity label');
    }
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto(`${base}/graph?view=overview&owner=hide`);
  await canvas.waitFor();
  await search.fill('Rowan Vale');
  await page.getByRole('option', { name: /Rowan Vale/ }).first().click();
  await page.waitForURL(url => url.searchParams.get('focus') === 'nb-rowan' && !url.searchParams.has('view'));
  await page.getByRole('region', { name: 'Inspector: Rowan Vale' }).waitFor();

  assert.deepEqual(errors, []);
  console.log('Graph overview follow browser checks passed');
} finally { await browser.close(); }
