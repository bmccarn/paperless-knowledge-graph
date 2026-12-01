/** Each destination names itself in the browser tab, on direct entry, in-app navigation and history. */
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";

const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ["127.0.0.1", "localhost"].includes(new URL(base).hostname));
const suffix = " · Knowledge Graph";
let browser;
before(async () => { browser = await chromium.launch({ headless: true }); });
after(async () => { await browser?.close(); });

async function newPage(t) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, reducedMotion: "reduce" });
  t.after(() => context.close());
  assert.ok((await context.request.post(`${base}/api/_fixture/reset`)).ok());
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  return page;
}

/** Waits for the tab title, then checks that the head holds no second title. */
async function expectTitle(page, name) {
  const title = name + suffix;
  await page.waitForFunction(title => document.title === title, title).catch(async () => {
    assert.fail(`expected tab "${title}" on ${page.url()}, got "${await page.title()}"`);
  });
  assert.equal(await page.locator("head > title").count(), 1, `one tab title on ${page.url()}`);
}

const destinations = [
  ["/query", "Ask"],
  ["/documents", "Documents"],
  ["/documents/101", "January premium statement · Document 101"],
  ["/entities/review", "Entities"],
  ["/", "Status"],
  ["/hubs", "Hubs"],
  ["/debug", "Logs"],
  ["/gallery", "Component gallery"],
  ["/visual-missing-page", "Page not found"],
  ["/graph?focus=nb-rowan", "Focus · Graph"],
  ["/graph?focus=nb-rowan&view=explore", "Explore · Graph"],
  ["/graph?focus=nb-rowan&view=timeline", "Timeline · Graph"],
  ["/graph?focus=nb-rowan&view=table", "Table · Graph"],
  ["/graph?view=path", "Paths · Graph"],
  ["/graph?view=overview", "Overview · Graph"],
];

test("direct entry titles every destination", { timeout: 120000 }, async t => {
  const page = await newPage(t);
  for (const [route, name] of destinations) {
    await page.goto(`${base}${route}`);
    await expectTitle(page, name);
  }
});

test("server HTML names the graph tab before hydration", async t => {
  const context = await browser.newContext({ javaScriptEnabled: false });
  t.after(() => context.close());
  const page = await context.newPage();
  await page.goto(`${base}/graph?focus=nb-rowan&view=table`);
  assert.equal(await page.title(), `Graph${suffix}`);
  assert.equal(await page.locator("head > title").count(), 1);
});

test("in-app navigation, Back and Forward update the title", { timeout: 60000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/query`);
  await expectTitle(page, "Ask");
  const nav = page.getByRole("navigation", { name: "Main", exact: true });
  const visited = ["Ask"];
  for (const [label, name] of [["Documents", "Documents"], ["Entities", "Entities"], ["Status", "Status"], ["Hubs", "Hubs"], ["Logs", "Logs"], ["Graph", "Focus · Graph"]]) {
    await nav.getByRole("link", { name: label, exact: true }).click();
    await expectTitle(page, name);
    visited.push(name);
  }
  for (const view of ["Explore", "Timeline", "Table", "Paths"]) {
    await page.getByRole("toolbar", { name: "View" }).getByRole("button", { name: view, exact: true }).click();
    await expectTitle(page, `${view} · Graph`);
    visited.push(`${view} · Graph`);
  }
  for (const [route, name] of [["/gallery", "Component gallery"], ["/visual-missing-page", "Page not found"]]) {
    await page.evaluate(route => window.next.router.push(route), route);
    await expectTitle(page, name);
    visited.push(name);
  }
  for (const name of visited.slice(0, -1).reverse()) {
    await page.goBack();
    await expectTitle(page, name);
  }
  for (const name of visited.slice(1)) {
    await page.goForward();
    await expectTitle(page, name);
  }
});

test("document titles differ, fall back while pending or failed, and clear on navigation", { timeout: 60000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/documents/101`);
  await expectTitle(page, "January premium statement · Document 101");
  let release;
  const held = new Promise(resolve => { release = resolve; });
  await page.route("**/api/document/9001/detail", async route => { await held; await route.continue(); });
  await page.evaluate(() => window.next.router.push("/documents/9001"));
  await expectTitle(page, "Loading document");
  release();
  await expectTitle(page, "Synthetic archive 001 · Document 9001");
  await page.goBack();
  await expectTitle(page, "January premium statement · Document 101");
  await page.goto(`${base}/documents/999999`);
  await expectTitle(page, "Document unavailable");
  await page.route("**/api/document/101/detail", route => route.fulfill({ status: 503, json: { detail: "Unavailable" } }));
  await page.goto(`${base}/documents/101`);
  await expectTitle(page, "Document unavailable");
});
