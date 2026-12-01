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

/** What the reader sees: the address, the tab title and the page heading. */
const shown = page => page.evaluate(() => ({ url: location.href, title: document.title, h1: document.querySelector("h1")?.textContent ?? "" }));

/** Main-frame document requests still in flight, so a step can wait for a document load Next started. */
function documentLoads(page) {
  const pending = new Set();
  page.on("request", request => { if (request.isNavigationRequest() && request.frame() === page.mainFrame()) pending.add(request); });
  for (const event of ["requestfinished", "requestfailed"]) page.on(event, request => pending.delete(request));
  return pending;
}

/** Back or Forward must restore the address, tab title and heading seen on arrival. */
async function traverse(page, move, expected, loads) {
  await page.evaluate(() => { window.__sameDocument = true; });
  // Next 16.4.6 can answer the step with a full document load, which aborts Playwright's wait but not the step.
  await move().catch(error => { if (!/ERR_ABORTED|detached|Not attached/.test(error.message)) throw error; });
  await page.waitForFunction(e => location.href === e.url && document.title === e.title && document.querySelector("h1")?.textContent === e.h1, expected)
    .catch(async () => assert.deepEqual(await shown(page), expected));
  // A step taken while that load is in flight or before the new document hydrates can be lost to the load.
  await page.waitForTimeout(100);
  while (loads.size) await page.waitForTimeout(50);
  await page.waitForLoadState("load");
  if (!await page.evaluate(() => window.__sameDocument)) await page.waitForFunction(() => !!window.next?.router);
  assert.deepEqual(await shown(page), expected);
}

/**
 * A Back or Forward step taken without waiting: Next 16.4.6 may lose the step to a document load,
 * so the check is only that the page shown belongs to the address, as seen on arrival.
 */
async function rapidStep(page, move, visited) {
  await move().catch(error => { if (!/ERR_ABORTED|detached|Not attached/.test(error.message)) throw error; });
  await page.waitForFunction(visited => {
    const entry = visited.find(entry => entry.url === location.href);
    return entry && document.title === entry.title && document.querySelector("h1")?.textContent === entry.h1;
  }, visited, { timeout: 5000 }).catch(async () => assert.fail(`page does not match its address: ${JSON.stringify(await shown(page))}`));
  return page.url();
}

/** Opens every sidebar route, the Graph views and the gallery, then the missing route, and walks history both ways. */
async function historyWalk(page, openMissing, rapid = false) {
  const visited = [];
  const arrive = async name => {
    await expectTitle(page, name);
    await page.locator("h1").first().waitFor();
    visited.push(await shown(page));
  };
  await page.goto(`${base}/query`);
  await arrive("Ask");
  const nav = page.getByRole("navigation", { name: "Main", exact: true });
  for (const [label, name] of [["Documents", "Documents"], ["Entities", "Entities"], ["Status", "Status"], ["Hubs", "Hubs"], ["Logs", "Logs"], ["Graph", "Focus · Graph"]]) {
    await nav.getByRole("link", { name: label, exact: true }).click();
    await arrive(name);
  }
  for (const view of ["Explore", "Timeline", "Table", "Paths"]) {
    await page.getByRole("toolbar", { name: "View" }).getByRole("button", { name: view, exact: true }).click();
    await arrive(`${view} · Graph`);
  }
  await page.evaluate(() => window.next.router.push("/gallery"));
  await arrive("Component gallery");
  await openMissing();
  await arrive("Page not found");
  const loads = documentLoads(page);
  for (const entry of visited.slice(0, -1).reverse()) await (rapid ? rapidStep(page, () => page.goBack(), visited) : traverse(page, () => page.goBack(), entry, loads));
  const forward = [page.url()];
  for (const entry of visited.slice(1)) forward.push(await (rapid ? rapidStep(page, () => page.goForward(), visited) : traverse(page, () => page.goForward(), entry, loads)));
  // A lost step may skip an entry, but one Forward step must still move the address from outside Graph into Graph.
  if (rapid) assert.ok(forward.some((url, step) => step > 0 && new URL(url).pathname === "/graph" && new URL(forward[step - 1]).pathname !== "/graph"),
    `Forward never moved into Graph: ${forward.join(" ")}`);
}

test("in-app navigation, Back and Forward update the title", { timeout: 90000 }, async t => {
  const page = await newPage(t);
  // Next loads a missing route as a new document, so later steps cross documents.
  await historyWalk(page, () => page.evaluate(() => window.next.router.push("/visual-missing-page")));
});

test("Back and Forward across a typed address keep address, title and heading together", { timeout: 90000 }, async t => {
  const page = await newPage(t);
  await historyWalk(page, () => page.goto(`${base}/visual-missing-page`));
});

test("rapid Back and Forward across a typed address never leave a page under another address", { timeout: 180000 }, async t => {
  // The stale page appears in roughly half of the walks without the fix, so three walks almost always meet it.
  for (let walk = 0; walk < 3; walk++) {
    const page = await newPage(t);
    await historyWalk(page, () => page.goto(`${base}/visual-missing-page`), true);
    await page.context().close();
  }
});

/**
 * Leaves the address on `path` while the app still shows the previous page, then fires popstate:
 * the state Next 16.4.6 can leave after Back or Forward (see history-sync.tsx). Next ignores a null state.
 */
const strand = (page, path) => page.evaluate(path => {
  History.prototype.replaceState.call(history, history.state, "", path);
  dispatchEvent(new PopStateEvent("popstate", { state: null }));
}, path);

/**
 * Counts router.replace calls from the moment Next publishes its router (useRouter copies the method
 * at mount), and marks the document, so a reload shows as a missing mark.
 */
async function watchRecovery(page) {
  await page.context().addInitScript(() => {
    let next;
    Object.defineProperty(window, "next", { configurable: true, get: () => next, set(value) {
      let router;
      Object.defineProperty(value, "router", { configurable: true, enumerable: true, get: () => router, set(instance) {
        const replace = instance.replace;
        instance.replace = (...args) => { window.__replaces++; return replace.apply(instance, args); };
        router = instance;
      } });
      next = value;
    } });
  });
  await page.reload();
  await page.waitForFunction(() => !!window.next?.router);
  await page.evaluate(() => { window.__replaces = 0; window.__sameDocument = true; });
}
const recovery = page => page.evaluate(() => ({ replaces: window.__replaces, sameDocument: window.__sameDocument === true }));

test("a stale page catches up with its address once, without a reload", { timeout: 30000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/debug`);
  await expectTitle(page, "Logs");
  await watchRecovery(page);
  await strand(page, "/hubs");
  await expectTitle(page, "Hubs");
  await page.getByRole("heading", { name: "Hubs", level: 1 }).waitFor();
  await page.waitForTimeout(2500);
  assert.deepEqual(await recovery(page), { replaces: 1, sameDocument: true });
  assert.equal(new URL(page.url()).pathname, "/hubs");
  // A second step supersedes the first: only the last address counts.
  await strand(page, "/debug");
  await page.waitForTimeout(200);
  await strand(page, "/");
  await expectTitle(page, "Status");
  await page.waitForTimeout(2500);
  assert.deepEqual(await recovery(page), { replaces: 2, sameDocument: true });
});

test("an unsaved report typed before Back keeps its page", { timeout: 30000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/documents/101`);
  await expectTitle(page, "January premium statement · Document 101");
  await watchRecovery(page);
  const note = page.getByRole("textbox", { name: "Extraction review report", exact: true });
  await note.fill("Synthetic note typed before Back");
  await strand(page, "/hubs");
  await page.waitForTimeout(2500);
  assert.equal(await note.inputValue(), "Synthetic note typed before Back");
  assert.equal(await page.title(), `January premium statement · Document 101${suffix}`);
  assert.deepEqual(await recovery(page), { replaces: 0, sameDocument: true });
  // Once the field is empty again, the next step catches up.
  await note.fill("");
  await strand(page, "/debug");
  await expectTitle(page, "Logs");
  assert.deepEqual(await recovery(page), { replaces: 1, sameDocument: true });
});

test("a changed log level does not hold a stale Logs page", { timeout: 30000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/debug`);
  await expectTitle(page, "Logs");
  await watchRecovery(page);
  await page.getByRole("combobox", { name: "Minimum log level", exact: true }).selectOption("ERROR");
  await strand(page, "/hubs");
  await expectTitle(page, "Hubs");
  assert.deepEqual(await recovery(page), { replaces: 1, sameDocument: true });
});

test("text typed after Back or Forward keeps the page it was typed on", { timeout: 30000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/documents/101`);
  await expectTitle(page, "January premium statement · Document 101");
  await watchRecovery(page);
  await strand(page, "/hubs");
  const note = page.getByRole("textbox", { name: "Extraction review report", exact: true });
  await note.fill("Synthetic note typed during Back");
  await page.waitForTimeout(2500);
  assert.equal(await note.inputValue(), "Synthetic note typed during Back");
  assert.equal(await page.title(), `January premium statement · Document 101${suffix}`);
  assert.deepEqual(await recovery(page), { replaces: 0, sameDocument: true });
});

test("an unsent Ask draft keeps the Ask page", { timeout: 30000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/query`);
  await expectTitle(page, "Ask");
  await watchRecovery(page);
  const composer = page.getByRole("textbox", { name: "Ask a question", exact: true });
  await composer.fill("Synthetic unsent question");
  await strand(page, "/hubs");
  await page.waitForTimeout(2500);
  assert.equal(await page.title(), `Ask${suffix}`);
  assert.equal(await composer.inputValue(), "Synthetic unsent question");
  assert.deepEqual(await recovery(page), { replaces: 0, sameDocument: true });
  // The draft is kept per tab, so it also comes back after the reader leaves Ask and returns.
  await page.getByRole("navigation", { name: "Main", exact: true }).getByRole("link", { name: "Hubs", exact: true }).click();
  await expectTitle(page, "Hubs");
  await page.getByRole("navigation", { name: "Main", exact: true }).getByRole("link", { name: "Ask", exact: true }).click();
  await expectTitle(page, "Ask");
  assert.equal(await composer.inputValue(), "Synthetic unsent question");
});

test("ordinary, slow and superseded navigation need no catch-up", { timeout: 60000 }, async t => {
  const page = await newPage(t);
  await page.goto(`${base}/query`);
  await expectTitle(page, "Ask");
  await watchRecovery(page);
  const nav = page.getByRole("navigation", { name: "Main", exact: true });
  for (const [label, name] of [["Documents", "Documents"], ["Hubs", "Hubs"]]) {
    await nav.getByRole("link", { name: label, exact: true }).click();
    await expectTitle(page, name);
  }
  for (const [move, name] of [[() => page.goBack(), "Documents"], [() => page.goBack(), "Ask"], [() => page.goForward(), "Documents"]]) {
    await move();
    await expectTitle(page, name);
  }
  // A slow navigation that Back supersedes before it arrives.
  let held = 0;
  await page.route("**/*", async route => {
    if (route.request().headers().rsc) { held++; await new Promise(resolve => setTimeout(resolve, 2000)); }
    await route.continue().catch(() => {});
  });
  // The gallery has no sidebar link, so nothing prefetched it and its page data is held.
  await page.evaluate(() => { window.next.router.push("/gallery"); });
  while (!held) await page.waitForTimeout(20);
  await page.goBack();
  await expectTitle(page, "Ask");
  await page.waitForTimeout(3500);
  assert.ok(held > 0, "the gallery navigation was held");
  assert.equal(await page.title(), `Ask${suffix}`);
  assert.equal(new URL(page.url()).pathname, "/query");
  assert.deepEqual(await recovery(page), { replaces: 0, sameDocument: true });
  await page.unroute("**/*");
  // Back and Forward restore from Next's cache; the slow part is the page's own data, held past the catch-up delay.
  await page.evaluate(() => window.next.router.push("/documents/101"));
  await expectTitle(page, "January premium statement · Document 101");
  await page.evaluate(() => window.next.router.push("/hubs"));
  await expectTitle(page, "Hubs");
  let release;
  const released = new Promise(resolve => { release = resolve; });
  let detail = 0;
  await page.route("**/api/document/101/detail", async route => { detail++; await released; await route.continue(); });
  await page.goBack();
  await expectTitle(page, "Loading document");
  await page.waitForTimeout(2500);
  assert.equal(detail, 1);
  assert.equal(await page.title(), `Loading document${suffix}`);
  release();
  await expectTitle(page, "January premium statement · Document 101");
  assert.equal(new URL(page.url()).pathname, "/documents/101");
  assert.deepEqual(await recovery(page), { replaces: 0, sameDocument: true });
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
