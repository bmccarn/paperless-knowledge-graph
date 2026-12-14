/** Explore at /graph?focus=<id>&view=explore: the start ring, the handle, expansion, Back, collapse, hop 3, the limits and the states. */
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE || 'playwright');
const base = process.env.UI_TEST_BASE_URL || 'http://127.0.0.1:3002';
assert.ok(['127.0.0.1', 'localhost'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-explore-ui');
await mkdir(artifacts, { recursive: true });
const browser = await chromium.launch({ headless: true });
const errors = [];
const root = `${base}/graph?focus=ex-policy&view=explore`;

/** A page that records where each canvas text is drawn: labels at their node, the handle at its own center. */
async function newPage(viewport = { width: 1440, height: 900 }) {
  const context = await browser.newContext({ viewport });
  await context.addInitScript(() => {
    window.__frame = {};
    const proto = CanvasRenderingContext2D.prototype;
    const clearRect = proto.clearRect;
    proto.clearRect = function (...args) {
      if (this.canvas.isConnected) window.__frame = {};
      return clearRect.apply(this, args);
    };
    const fillText = proto.fillText;
    proto.fillText = function (text, ...rest) {
      if (this.canvas.isConnected) {
        const point = new DOMPoint(0, 0).matrixTransform(this.getTransform());
        window.__frame[text] = { x: point.x / devicePixelRatio, y: point.y / devicePixelRatio };
      }
      return fillText.call(this, text, ...rest);
    };
  });
  const page = await context.newPage();
  page.on('console', message => { if (message.type() === 'error' && !/\b(404|503)\b/.test(message.text())) errors.push(message.text()); });
  page.on('pageerror', error => errors.push(error.message));
  return page;
}
const caption = page => page.getByRole('status').filter({ hasText: /^Explore from / }).first();
/** Wait for the caption, optional painted label, then for the camera, canvas size and painted positions to stay still. */
async function settle(page, text, expectedLabel = null) {
  await caption(page).filter({ hasText: text }).waitFor({ state: 'attached' });
  await page.evaluate(() => { window.__still = null; });
  await page.waitForFunction(label => {
    const canvas = document.querySelector('canvas');
    const zoom = canvas?.__zoom;
    const entries = Object.entries(window.__frame);
    if (!zoom || zoom.k === 1 || !entries.length) return false;
    if (label && !window.__frame[label]) return false;
    const signature = JSON.stringify([
      zoom,
      canvas.width,
      canvas.height,
      entries.sort(([a], [b]) => a.localeCompare(b)).map(([k, p]) => [k, Math.round(p.x), Math.round(p.y)]),
    ]);
    if (window.__still?.signature !== signature) window.__still = { signature, since: Date.now() };
    return Date.now() - window.__still.since > 400;
  }, expectedLabel);
  return page.evaluate(() => window.__frame);
}
const params = page => new URL(page.url()).searchParams;
/**
 * Rest the pointer on the canvas's bottom-left corner, where no node is drawn. force-graph keeps hovering whatever comes
 * under the last pointer position it saw on the canvas, even after the pointer leaves it or the camera moves.
 */
async function park(page) {
  const box = await page.locator('canvas').first().boundingBox();
  await page.mouse.move(box.x + 8, box.y + box.height - 8);
}
/** Click a point recorded on the canvas, in canvas pixels, then park the pointer. */
async function clickAt(page, point) {
  const box = await page.locator('canvas').first().boundingBox();
  await page.mouse.click(box.x + point.x, box.y + point.y);
  await park(page);
}
const inspector = page => page.getByRole('complementary', { name: 'Evidence inspector' });
const trail = page => page.getByRole('region', { name: 'Explored from Policy KT-9030 (auto)' });

try {
  const page = await newPage();
  // The start ring: the 8 strongest of 10 links, plus 3 links among them that only the subgraph route returns.
  await page.goto(root);
  let frame = await settle(page, 'Explore from Policy KT-9030 (auto): 9 entities, 11 links, 1 hop.');
  assert.equal(await page.getByRole('img').first().getAttribute('aria-label'), 'Explore from Policy KT-9030 (auto): 9 entities, 11 links, 1 hop.');
  assert.equal(await page.getByRole('toolbar', { name: 'View' }).getByRole('button', { pressed: true }).textContent(), 'Explore');
  for (const name of ['Bayview Mutual', 'Lena Ortiz', '2021 Mazda CX-5', 'Calder Bay', 'Policy KT-8841 (2025)']) assert.ok(frame[name], `${name} is on the ring`);
  for (const name of ['Owen Pratt', 'Tidewater Credit Union', 'Car loan CL-7710']) assert.equal(frame[name], undefined, `${name} is not in view yet`);
  assert.equal(await trail(page).getByRole('listitem').count(), 1);
  assert.equal(await inspector(page).count(), 0, 'no inspector until something is selected');

  // Selecting a node shows its handle with the entities it could add; the handle expands it.
  const length = await page.evaluate(() => history.length);
  await clickAt(page, frame['2021 Mazda CX-5']);
  await page.waitForURL(url => url.searchParams.get('sel') === 'ex-car');
  await inspector(page).getByRole('button', { name: 'Show 6 more links from here' }).waitFor();
  frame = await settle(page, '9 entities', '+8');
  assert.ok(frame['+8'], 'the car has 8 entities not in view');
  // clickAt parks the pointer: a hovered node's handle would replace the selected node's.
  await clickAt(page, frame['+8']);
  await page.waitForURL(url => url.searchParams.get('x') === 'ex-car');
  frame = await settle(page, 'Explore from Policy KT-9030 (auto): 15 entities, 21 links, 2 hops.', '+2');
  assert.equal(await page.evaluate(() => history.length), length + 1, 'an expansion is one history entry');
  for (const name of ['Car loan CL-7710', 'Bayline Auto Body', 'Tidewater Credit Union', 'DMV, Calder Bay office', 'Recall notice, 2025']) assert.ok(frame[name], name);
  assert.equal(frame['Northshore Mazda'], undefined, 'at most 6 new entities');
  assert.ok(frame['+2'], 'two entities remain');
  assert.match(await trail(page).getByRole('listitem').nth(1).textContent(), /2021 Mazda CX-5\+6/);
  // Its links to entities already in view are drawn: the holder (a loop to the start ring) and the root.
  const linked = await inspector(page).getByRole('list', { name: 'Linked in this view' }).getByRole('listitem').allTextContents();
  assert.ok(linked.some(text => text.startsWith('Lena Ortiz') && text.includes('Owner of')), linked.join(' | '));
  assert.ok(linked.some(text => text.startsWith('Policy KT-9030 (auto)')));
  assert.equal(linked.length, 8);

  // Back restores the previous view and URL; Forward returns.
  await page.goBack();
  await page.waitForURL(url => !url.searchParams.has('x'));
  await settle(page, ': 9 entities, 11 links, 1 hop.');
  assert.equal(params(page).get('sel'), 'ex-car');
  assert.equal(params(page).get('view'), 'explore');
  await page.goForward();
  await settle(page, ': 15 entities');

  // - collapses the selected node and + grows it again; a second expansion adds what is left, then nothing remains.
  await page.keyboard.press('-');
  await page.waitForURL(url => !url.searchParams.has('x'));
  await settle(page, ': 9 entities');
  await page.keyboard.press('+');
  await page.waitForURL(url => url.searchParams.get('x') === 'ex-car');
  await settle(page, ': 15 entities');
  await inspector(page).getByRole('button', { name: 'Show 2 more links from here' }).click();
  await page.waitForURL(url => url.searchParams.get('x') === 'ex-car,ex-car');
  await settle(page, ': 17 entities');
  await page.waitForFunction(() => window.__frame['All links shown'], null, { timeout: 10000 });
  assert.equal(await inspector(page).getByRole('button', { name: 'All links shown' }).isDisabled(), true);

  // Collapse in the trail removes the branch and everything added through it.
  await page.goto(`${root}&x=ex-car,ex-loan`);
  await settle(page, ': 18 entities, 24 links, 3 hops.');
  await trail(page).getByRole('button', { name: 'Collapse 2021 Mazda CX-5' }).click();
  await page.waitForURL(url => !url.searchParams.has('x'));
  await settle(page, ': 9 entities');

  // A hop-3 node offers Open in Focus instead of expanding, on its handle, in the inspector and on +.
  await page.goto(`${root}&x=ex-car,ex-loan&sel=ex-servicer`);
  await inspector(page).getByRole('button', { name: 'Open in Focus' }).waitFor();
  frame = await settle(page, ': 18 entities, 24 links, 3 hops.', 'Open in Focus');
  assert.ok(frame['Open in Focus'], 'the handle reads Open in Focus');
  assert.equal(await inspector(page).getByRole('button', { name: /^Show / }).count(), 0);
  await page.keyboard.press('+');
  await page.waitForURL(url => url.searchParams.get('focus') === 'ex-servicer');
  assert.equal(params(page).has('view'), false);
  assert.equal(params(page).has('x'), false);

  // At 20 expansions, + explains the limit and changes nothing.
  const full = ['ex-car', ...Array.from({ length: 19 }, (_, index) => `gone-${index}`)].join(',');
  await page.goto(`${root}&x=${full}&sel=ex-loan`);
  await settle(page, ': 15 entities');
  const before = page.url();
  await page.keyboard.press('+');
  await page.getByText('This view holds at most 20 expansions. Collapse a branch or open one entity in Focus.').waitFor();
  assert.equal(page.url(), before);

  // A summary that fails, here an entity removed since (404), leaves the view as it was and offers Retry in the trail.
  let fail = true;
  await page.route('**/api/graph/node/ex-loan?summary=1', route => (fail ? route.fulfill({ status: 404, json: { detail: 'Not found' } }) : route.fallback()));
  await page.goto(`${root}&x=ex-car,ex-loan`);
  await trail(page).getByRole('alert').filter({ hasText: 'Links of Car loan CL-7710 did not load.' }).waitFor();
  frame = await settle(page, ': 15 entities');
  assert.equal(frame['Saltmarsh Lending'], undefined);
  fail = false;
  await trail(page).getByRole('button', { name: 'Retry' }).click();
  await settle(page, ': 18 entities, 24 links, 3 hops.');

  // The handle of a hovered node, not selected, stays while the pointer crosses to it, and expands the node.
  await page.unroute('**/api/graph/node/ex-loan?summary=1');
  await page.goto(root);
  frame = await settle(page, ': 9 entities');
  const box = await page.locator('canvas').first().boundingBox();
  await page.mouse.move(box.x + frame['2021 Mazda CX-5'].x, box.y + frame['2021 Mazda CX-5'].y);
  const handle = await (await page.waitForFunction(() => window.__frame['+8'])).jsonValue();
  await page.mouse.move(box.x + handle.x, box.y + handle.y, { steps: 8 });
  await page.mouse.down();
  await page.mouse.up();
  await page.waitForURL(url => url.searchParams.get('x') === 'ex-car');
  assert.equal(params(page).has('sel'), false);

  // Keyboard route: a trail name selects its node, the root offers its own expansion, and a link's ends select nodes.
  await page.goto(root);
  await settle(page, ': 9 entities');
  await trail(page).getByRole('button', { name: 'Policy KT-9030 (auto)', exact: true }).focus();
  await page.keyboard.press('Enter');
  await page.waitForURL(url => url.searchParams.get('sel') === 'ex-policy');
  await inspector(page).getByRole('button', { name: 'Show 2 more links from here' }).waitFor();
  await inspector(page).getByRole('list', { name: 'Linked in this view' }).getByRole('button', { name: /^2021 Mazda CX-5/ }).press('Enter');
  await page.waitForURL(url => url.searchParams.get('sel') === 'ex-policy~COVERS~ex-car');
  await page.getByRole('region', { name: 'Inspector: link' }).getByRole('button', { name: '2021 Mazda CX-5', exact: true }).press('Enter');
  await page.waitForURL(url => url.searchParams.get('sel') === 'ex-car');
  const growCar = inspector(page).getByRole('button', { name: 'Show 6 more links from here' });
  await growCar.click({ trial: true }); // enabled once the car's links arrive
  await settle(page, ': 9 entities', '+8');
  const keyboardZoom = await page.locator('canvas').first().evaluate(canvas => canvas.__zoom.k);
  await growCar.press('Enter');
  await page.waitForURL(url => url.searchParams.get('x') === 'ex-car');
  const grown = await settle(page, ': 15 entities', '+2');
  assert.equal(await page.locator('canvas').first().evaluate(canvas => canvas.__zoom.k), keyboardZoom,
    'Expanding from the keyboard after the inspector opens preserves zoom');
  assert.ok(grown['Car loan CL-7710'], 'The new branch is visible after expanding from the inspector');

  // A selected node whose links did not load offers Retry in the inspector.
  let failCar = true;
  await page.route('**/api/graph/node/ex-car?summary=1', route => (failCar ? route.fulfill({ status: 503, json: { detail: 'Synthetic failure' } }) : route.fallback()));
  await page.goto(`${root}&sel=ex-car`);
  const retryCar = inspector(page).getByRole('button', { name: 'Links did not load. Retry' });
  await retryCar.waitFor();
  failCar = false;
  await retryCar.click();
  await inspector(page).getByRole('button', { name: 'Show 6 more links from here' }).waitFor();

  // Sparse and empty roots.
  // Reach an entity by name and keyboard without depending on the renderer's label budget.
  await page.goto(`${root}&x=ex-car,ex-loan`);
  await trail(page).getByText(/^Browse 18 entities/).click();
  const find = trail(page).getByRole('searchbox', { name: 'Find in this graph' });
  await find.fill('missing company');
  await trail(page).getByText('No entity in this graph matches.').waitFor();
  await find.fill('Saltmarsh');
  await find.press('ArrowDown');
  assert.match(await page.evaluate(() => document.activeElement.textContent), /Saltmarsh Lending/);
  await page.keyboard.press('Enter');
  await page.waitForURL(url => url.searchParams.get('sel') === 'ex-servicer');
  await inspector(page).getByRole('button', { name: 'Open in Focus' }).waitFor();
  // Remove the branch that supplies the selected relationship. Its URL must not resurrect a stale selection.
  await page.goto(`${root}&x=ex-car,ex-loan&sel=ex-loan~PAID_TO~ex-servicer`);
  await page.getByRole('region', { name: 'Inspector: link' }).waitFor();
  const shelf = page.getByRole('region', { name: /^Evidence ·/ });
  assert.equal(await shelf.locator('a[data-marked]').count(), 3, 'the loan link shows its own three records');
  await trail(page).getByRole('button', { name: 'Collapse Car loan CL-7710' }).click();
  await page.waitForURL(url => url.searchParams.get('x') === 'ex-car' && !url.searchParams.has('sel'));

  await page.goto(`${base}/graph?focus=ex-hq&view=explore`);
  await settle(page, 'Explore from 12 Wharf Rd: 2 entities, 1 link, 1 hop.');
  await page.goto(`${base}/graph?focus=nb-leaf&view=explore`);
  await page.getByText('No direct links extracted. This entity appears in 2 documents.').waitFor();
  await page.screenshot({ path: path.join(artifacts, 'explore-desktop.png') });

  // Phone: 6 starting links and 4 per expansion; the trail is a sheet behind a 56 px peek.
  const phone = await newPage({ width: 390, height: 844 });
  await phone.goto(root);
  await settle(phone, ': 7 entities');
  const peek = phone.getByRole('button', { name: /^Explored from Policy KT-9030 \(auto\)/ });
  assert.equal((await peek.boundingBox()).height, 56);
  await peek.click();
  const sheetTrail = phone.getByRole('dialog').getByRole('region', { name: 'Explored from Policy KT-9030 (auto)' });
  await sheetTrail.waitFor();
  assert.equal((await sheetTrail.getByRole('button', { name: 'Policy KT-9030 (auto)', exact: true }).boundingBox()).height, 44);
  await phone.keyboard.press('Escape');
  await phone.goto(`${root}&sel=ex-car`);
  await settle(phone, ': 7 entities');
  const more = inspector(phone).getByRole('button', { name: 'Show more links' });
  assert.equal((await more.boundingBox()).height, 44);
  await more.click();
  await phone.waitForURL(url => url.searchParams.get('x') === 'ex-car');
  await settle(phone, ': 11 entities');
  assert.equal(await inspector(phone).getByRole('button', { name: 'Collapse' }).evaluate(element => element.getBoundingClientRect().height), 44);
  // A name in the trail sheet selects its entity: the sheet closes and the inspector opens.
  await inspector(phone).getByRole('button', { name: 'Clear selection' }).click();
  await phone.waitForURL(url => !url.searchParams.has('sel'));
  await peek.click();
  const carRow = sheetTrail.getByRole('button', { name: '2021 Mazda CX-5', exact: true });
  await carRow.waitFor();
  assert.equal((await carRow.boundingBox()).height, 44);
  assert.equal((await sheetTrail.getByRole('button', { name: 'Collapse 2021 Mazda CX-5' }).boundingBox()).height, 44);
  await carRow.click();
  await phone.waitForURL(url => url.searchParams.get('sel') === 'ex-car');
  await inspector(phone).getByRole('button', { name: 'Collapse' }).waitFor();
  assert.equal(await phone.getByRole('dialog').count(), 0);
  await phone.screenshot({ path: path.join(artifacts, 'explore-phone.png') });

  assert.deepEqual(errors, []);
  console.log('Explore browser checks passed');
} finally {
  await browser.close();
}
