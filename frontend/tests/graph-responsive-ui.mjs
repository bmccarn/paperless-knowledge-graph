/** Tablet and phone layouts of Focus and the archive map: the bottom-sheet inspector, evidence taps, focus return and the phone list and map. */
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ['localhost', '127.0.0.1'].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || '.browser-artifacts/graph-responsive-ui');
await mkdir(artifacts, { recursive: true });

const browser = await chromium.launch();
const errors = [];
const open = async (width, height = 1024, options = {}) => {
  const page = await browser.newPage({ viewport: { width, height }, hasTouch: true, ...options });
  page.setDefaultTimeout(15000);
  page.on('pageerror', error => errors.push(error.message));
  return page;
};
const box = locator => locator.boundingBox();
/** The element a tap at the center of `locator` lands on, as the link it is in, or null. */
const hitHref = (page, b) => page.evaluate(([x, y]) => document.elementFromPoint(x, y)?.closest('a')?.getAttribute('href') ?? null, [b.x + b.width / 2, b.y + b.height / 2]);
const inspector = page => page.getByRole('complementary', { name: 'Evidence inspector' });
const map = page => page.getByRole('img', { name: /^Map of the archive:/ });
/** Below 1024 px the inspector is a sheet under the map, as wide as it; from 1024 px a 380 px column beside it. */
async function assertLayout(page, width, workspace) {
  const aside = await box(inspector(page));
  const area = await box(workspace);
  if (width >= 1024) {
    assert.equal(Math.round(aside.width), 380, `${width}: a 380 px inspector`);
    assert.ok(aside.x >= area.x + area.width - 1, `${width}: the inspector is beside the workspace`);
  } else {
    assert.ok(Math.abs(aside.width - area.width) <= 1, `${width}: the sheet is as wide as the workspace (${aside.width} and ${area.width})`);
    assert.ok(aside.y >= area.y + area.height - 1, `${width}: the sheet is under the workspace`);
  }
}

try {
  // Direct Graph entry still opens Focus. Its preview link works with a keyboard or touch.
  for (const width of [390, 768, 1024, 1440]) {
    const page = await open(width);
    await page.goto(`${base}/graph`);
    await page.waitForURL(url => url.searchParams.has('focus'));
    const link = page.getByRole('link', { name: 'Preview archive map', exact: true });
    assert.equal(await link.getAttribute('href'), '/graph?view=overview');
    const search = page.getByRole('combobox', { name: 'Search entities' });
    assert.ok((await box(search)).width > 100, 'entity search has room for typed text');
    if (width === 1440) {
      await link.focus();
      await link.press('Enter');
    } else await link.tap();
    await page.waitForURL(url => url.searchParams.get('view') === 'overview');
    if (width < 768) await page.getByRole('list', { name: 'Groups' }).waitFor();
    else await map(page).waitFor();
    assert.ok((await box(search)).width > 100, 'archive search has room for typed text');
    assert.equal(await link.count(), 0, 'the preview has no link to itself');
    await page.goBack();
    await page.waitForURL(url => url.searchParams.has('focus'));
    await page.close();
  }

  // A group and one of its entities, read once at desktop width.
  const desk = await open(1440, 900);
  await desk.goto(`${base}/graph?view=overview`);
  await map(desk).waitFor();
  await desk.getByRole('button', { name: 'Show as list' }).click();
  await desk.getByRole('button', { name: 'Harbor Mutual Insurance', exact: true }).click();
  await desk.waitForURL(url => url.searchParams.get('sel')?.startsWith('grp:'));
  const group = new URL(desk.url()).searchParams.get('sel');
  await desk.close();

  // 1. Direct archive entry: the list below 768 px; the map with a bottom sheet from 768 to 1023 px; the column from 1024 px.
  for (const width of [767, 768, 1023, 1024]) {
    const page = await open(width);
    await page.goto(`${base}/graph?view=overview`);
    if (width < 768) {
      await page.getByRole('list', { name: 'Groups' }).getByRole('button').first().waitFor();
      assert.equal(await map(page).count(), 0, `${width}: no map at entry`);
    } else {
      await map(page).waitFor();
      await page.goto(`${base}/graph?view=overview&sel=${encodeURIComponent(group)}`);
      await inspector(page).getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();
      await assertLayout(page, width, page.getByRole('region', { name: 'Graph workspace' }));
      await page.screenshot({ path: path.join(artifacts, `archive-${width}.png`) });
    }
    await page.close();
  }

  // 2. Focus at 768 px with a link selected: the shelf stays above the sheet and a tap on a visible chip opens that document.
  const linkKey = await (async () => {
    const page = await open(1440, 900);
    await page.goto(`${base}/graph?focus=nb-rowan&view=table`);
    await page.getByRole('row').nth(1).click();
    await page.waitForURL(url => url.searchParams.has('sel'));
    const key = new URL(page.url()).searchParams.get('sel');
    await page.close();
    return key;
  })();
  for (const width of [768, 1023, 1024]) {
    const page = await open(width);
    await page.goto(`${base}/graph?focus=nb-rowan&sel=${encodeURIComponent(linkKey)}`);
    await page.locator('canvas').first().waitFor();
    await inspector(page).getByRole('button', { name: 'Clear selection' }).waitFor();
    await assertLayout(page, width, page.getByRole('region', { name: 'Graph workspace' }));
    const shelf = page.getByRole('region', { name: /^Evidence · / });
    const chip = shelf.getByRole('link').first();
    const target = await box(chip);
    const sheet = await box(inspector(page));
    if (width < 1024) assert.ok((await box(shelf)).y + (await box(shelf)).height <= sheet.y + 1, `${width}: the shelf is above the sheet`);
    assert.equal(await hitHref(page, target), await chip.getAttribute('href'), `${width}: a tap on the first chip reaches it`);
    await page.screenshot({ path: path.join(artifacts, `focus-${width}.png`) });
    if (width === 768) {
      const href = await chip.getAttribute('href');
      await chip.tap();
      await page.waitForURL(url => url.pathname === href);
    }
    await page.close();
  }

  // A landscape phone (844 x 390): the sheet is bounded, so the canvas keeps room and the shelf stays tappable.
  {
    const page = await open(844, 390);
    await page.goto(`${base}/graph?focus=nb-rowan&sel=${encodeURIComponent(linkKey)}`);
    await inspector(page).getByRole('button', { name: 'Clear selection' }).waitFor();
    const area = await box(page.getByRole('region', { name: 'Graph workspace' }));
    assert.ok(area.height >= 60, `landscape: the canvas keeps ${area.height} px`);
    const chip = page.getByRole('region', { name: /^Evidence · / }).getByRole('link').first();
    assert.equal(await hitHref(page, await box(chip)), await chip.getAttribute('href'), 'landscape: a tap on the first chip reaches it');
    await page.screenshot({ path: path.join(artifacts, 'focus-844x390.png') });
    await page.close();
  }

  // 3. At 768 px: evidence from the archive map opens its document, and closing the sheet returns focus to its trigger.
  {
    const page = await open(768);
    await page.goto(`${base}/graph?view=overview&sel=${encodeURIComponent(group)}`);
    const sheet = inspector(page);
    await sheet.getByRole('list', { name: /^The \d+ entities/ }).getByRole('button').first().tap();
    await sheet.getByRole('region', { name: 'Inspector: entity' }).waitFor();
    await sheet.getByRole('list', { name: /^Links of / }).getByRole('button').first().tap();
    const source = sheet.getByRole('link', { name: /^Open document/ }).first();
    await source.waitFor();
    const href = await source.getAttribute('href');
    await source.scrollIntoViewIfNeeded();
    assert.equal(await hitHref(page, await box(source)), href, 'the evidence link in the archive sheet is not covered');
    await source.tap();
    await page.waitForURL(url => url.pathname === href);
    await page.goBack();
    await sheet.waitFor();

    // Keyboard: a row of the group list opens the sheet; Clear selection returns focus to that row.
    await page.goto(`${base}/graph?view=overview`);
    await map(page).waitFor();
    await page.getByRole('button', { name: 'Show as list' }).click();
    const row = page.getByRole('button', { name: 'Harbor Mutual Insurance', exact: true });
    await row.focus();
    await page.keyboard.press('Enter');
    await sheet.getByRole('button', { name: 'Clear selection' }).click();
    await sheet.waitFor({ state: 'detached' });
    assert.equal(await row.evaluate(element => element === document.activeElement), true, 'focus returns to the group row');

    // Focus's Table: a row opens the sheet; Clear selection returns focus to that row.
    await page.goto(`${base}/graph?focus=nb-rowan&view=table`);
    const tableRow = page.getByRole('row').nth(1);
    await tableRow.focus();
    await page.keyboard.press('Enter');
    await sheet.getByRole('button', { name: 'Clear selection' }).click();
    await sheet.waitFor({ state: 'detached' });
    assert.equal(await tableRow.evaluate(element => element === document.activeElement), true, 'focus returns to the table row');
    await page.close();
  }

  // 4. At 390 px: the list, then Map; a relationship picked on the map stays selected in the list, with the same filters and counts.
  {
    const page = await open(390, 844, { isMobile: true });
    await page.goto(`${base}/graph?view=overview&owner=hide&sel=${encodeURIComponent(group)}`);
    // The group's sheet over the list; "Show on map" keeps the group selected on the map.
    const caption = await page.getByRole('status', { includeHidden: true }).filter({ hasText: /^Map of the archive:/ }).textContent();
    await page.getByRole('dialog', { name: 'Harbor Mutual Insurance' }).getByRole('button', { name: 'Show on map' }).tap();
    await map(page).waitFor();
    await inspector(page).getByRole('heading', { name: 'Harbor Mutual Insurance' }).waitFor();
    assert.equal(new URL(page.url()).searchParams.get('sel'), group, 'Show on map keeps the selection');
    assert.equal(new URL(page.url()).searchParams.get('owner'), 'hide', 'Map keeps the filters');
    assert.equal(await page.getByRole('status').filter({ hasText: /^Map of the archive:/ }).textContent(), caption, 'Map keeps the counts');
    await inspector(page).getByRole('button', { name: 'Clear selection' }).tap();
    await page.waitForURL(url => !url.searchParams.has('sel'));

    // Select on the map by touch: a group, an entity, then one of its relationships.
    // A phone's map draws no group names, so at the fit view tap around its middle until a tap lands inside a group.
    await page.getByRole('button', { name: 'Fit view' }).tap();
    await page.waitForTimeout(600);
    const sheet = inspector(page);
    const area = await box(map(page));
    for (const [dx, dy] of [[0, 0], [0, 20], [20, 0], [0, -20], [-20, 0], [40, 40], [-40, 40], [40, -40], [-40, -40], [0, 60], [60, 0], [0, -60], [-60, 0]]) {
      await page.touchscreen.tap(area.x + area.width / 2 + dx, area.y + area.height * 0.6 + dy);
      if (await sheet.getByRole('region', { name: 'Inspector: group' }).isVisible()) break;
    }
    await sheet.getByRole('region', { name: 'Inspector: group' }).waitFor();
    await assertLayout(page, 390, page.getByRole('region', { name: 'Graph workspace' }));
    await sheet.getByRole('list', { name: /^The \d+ entities/ }).getByRole('button').first().tap();
    await sheet.getByRole('list', { name: /^Links of / }).getByRole('button').first().tap();
    await sheet.getByRole('link', { name: /^Open document/ }).first().waitFor();
    const selection = new URL(page.url()).searchParams.get('sel');
    await page.screenshot({ path: path.join(artifacts, 'phone-map-390.png') });

    // Back to the list: the same selection in its sheet, reachable by keyboard down to its source.
    await page.getByRole('button', { name: 'Show as list' }).tap();
    const dialog = page.getByRole('dialog');
    await dialog.getByRole('link', { name: /^Open document/ }).first().waitFor();
    assert.equal(new URL(page.url()).searchParams.get('sel'), selection, 'the list keeps the selection');
    assert.equal(new URL(page.url()).searchParams.get('owner'), 'hide', 'the list keeps the filters');
    // The sheet is modal, so the caption behind it is hidden from the accessibility tree.
    assert.equal(await page.getByRole('status', { includeHidden: true }).filter({ hasText: /^Map of the archive:/ }).textContent(), caption, 'the list keeps the counts');
    await page.screenshot({ path: path.join(artifacts, 'phone-list-390.png') });
    let reached = false;
    for (let step = 0; step < 40 && !reached; step++) {
      await page.keyboard.press('Tab');
      reached = await page.evaluate(() => /^Open document/.test(document.activeElement?.textContent ?? '') && document.activeElement.closest('[role="dialog"]') !== null);
    }
    assert.ok(reached, 'Tab reaches the source of the relationship in the sheet');

    // Closing the sheet clears the selection and keeps the list. Its opener left with the map, so focus goes to Map.
    await dialog.getByRole('button', { name: 'Clear selection' }).tap();
    await dialog.waitFor({ state: 'detached' });
    assert.equal(new URL(page.url()).searchParams.has('sel'), false);
    await page.getByRole('list', { name: 'Groups' }).waitFor();
    assert.equal(await page.getByRole('button', { name: 'Map', exact: true }).evaluate(element => element === document.activeElement), true, 'focus goes to Map');

    // A group row opened by touch: closing its sheet returns focus to that row.
    const row = page.getByRole('list', { name: 'Groups' }).getByRole('button').first();
    await row.tap();
    const groupSheet = page.getByRole('dialog');
    await groupSheet.getByRole('button', { name: 'Close' }).tap();
    await groupSheet.waitFor({ state: 'detached' });
    assert.equal(await row.evaluate(element => element === document.activeElement), true, 'focus returns to the group row');

    // Keyboard only, from the list, with Tab and Enter: a group, Show on map, an entity, one of its relationships and its
    // source. Each step that removes the focused control leaves focus in the inspector, so Tab goes on from there.
    const inAside = () => page.evaluate(() => document.activeElement?.closest('aside[aria-label="Evidence inspector"]') !== null);
    const tabTo = async (test, what) => {
      for (let step = 0; step < 40; step++) {
        await page.keyboard.press('Tab');
        if (await page.evaluate(test)) return page.keyboard.press('Enter');
      }
      assert.fail(`Tab does not reach ${what}`);
    };
    await page.getByRole('list', { name: 'Groups' }).getByRole('button').first().focus();
    await page.keyboard.press('Enter');
    await page.getByRole('dialog').getByRole('button', { name: 'Show on map' }).waitFor();
    await tabTo(() => document.activeElement?.textContent === 'Show on map', 'Show on map');
    await inspector(page).getByRole('region', { name: 'Inspector: group' }).waitFor();
    assert.ok(await inAside(), 'after Show on map, focus is in the inspector');
    await tabTo(() => document.activeElement?.closest('ol') !== null, 'an entity of the group');
    await inspector(page).getByRole('list', { name: /^Links of / }).getByRole('button').first().waitFor();
    assert.ok(await inAside(), 'after an entity, focus is in the inspector');
    await tabTo(() => document.activeElement?.closest('ul[aria-label^="Links of "]') !== null, 'a relationship');
    const source = inspector(page).getByRole('link', { name: /^Open document/ }).first();
    await source.waitFor();
    assert.ok(await inAside(), 'after a relationship, focus is in the inspector');
    const href = await source.getAttribute('href');
    await tabTo(() => /^Open document/.test(document.activeElement?.textContent ?? ''), 'its source');
    await page.waitForURL(url => url.pathname === href);
    await page.close();
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}
