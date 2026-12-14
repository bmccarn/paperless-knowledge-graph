import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";
import { mkdir, writeFile } from "node:fs/promises";

const base = process.env.UI_TEST_BASE_URL || "http://127.0.0.1:3006";
const artifacts = process.env.UI_TEST_ARTIFACTS;
assert.ok(["127.0.0.1", "localhost"].includes(new URL(base).hostname));
let browser;
const results = [];
before(async () => {
  browser = await chromium.launch({ headless: true });
  if (artifacts) await mkdir(artifacts, { recursive: true });
});
after(async () => {
  await browser?.close();
  if (artifacts) await writeFile(`${artifacts}/results.json`, JSON.stringify(results, null, 2));
});
function deferred() {
  let resolve;
  const promise = new Promise(r => { resolve = r; });
  return { promise, resolve };
}
async function fixturePage(t) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  t.after(() => context.close());
  const identity = await context.request.get(`${base}/api/_fixture`);
  assert.equal((await identity.json()).fixture, "paperless-accuracy-ui-v1");
  await context.request.post(`${base}/api/_fixture/reset`);
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  return { context, page };
}
async function rendered(page) {
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
}
async function record(page, name) {
  results.push({ name, status: "passed" });
  if (artifacts) await page.screenshot({ path: `${artifacts}/${name}.png`, fullPage: true });
}

test("metadata-only freshness drift is explained and offers targeted repair", async t => {
  const { context, page } = await fixturePage(t);
  const status = await (await context.request.get(`${base}/api/status`)).json();
  status.freshness = { stale: true, paperless_documents: 303, indexed_documents: 303, missing_documents: 0,
    changed_since_index_documents: 1, modified_after_last_sync_documents: 0,
    drift: { changed_since_index: [{ id: 101, title: "Corrected source title" }] } };
  await page.route("**/api/status", route => route.fulfill({ json: status }));
  await page.goto(base);
  await page.getByText("The index is behind Paperless.", { exact: true }).waitFor();
  await page.getByRole("button", { name: "Details", exact: true }).click();
  assert.equal(await page.getByText("Changed since indexing:", { exact: true }).count(), 1);
  await page.getByText(/Corrected source title/).waitFor();
  await page.getByRole("button", { name: "Repair drift", exact: true }).click();
  await page.getByRole("alertdialog", { name: "Repair drift?" }).waitFor();
  await record(page, "metadata-freshness-repair");
});

test("failed recovery from an old conversation cannot overwrite a new pending question", async t => {
  const { page } = await fixturePage(t);
  const recovery = deferred(), recoveryStarted = deferred(), next = deferred(), nextStarted = deferred();
  let oldId, newId, count = 0;
  await page.route("**/api/query/stream", async route => {
    const request = route.request().postDataJSON();
    if (++count === 1) {
      oldId = request.conversation_id;
      await route.fulfill({ contentType: "text/event-stream", body: 'data: {"type":"error","message":"Synthetic failure"}\n\n' });
    } else {
      newId = request.conversation_id; nextStarted.resolve(); await next.promise;
      await route.fulfill({ contentType: "text/event-stream", body: 'data: {"type":"complete","answer":"NEW_ANSWER","sources":[]}\n\n' });
    }
  });
  // Recovery reads the old question's attempt status.
  await page.route(url => url.pathname.startsWith("/api/conversations/"), async route => {
    if (route.request().method() === "GET" && new URL(route.request().url()).pathname === `/api/conversations/${oldId}/status`) {
      recoveryStarted.resolve(); await recovery.promise;
      await route.fulfill({ status: 503, json: { detail: "Synthetic recovery failure" } });
    } else await route.continue();
  });
  t.after(() => { recovery.resolve(); next.resolve(); });
  await page.goto(`${base}/query`);
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("OLD_QUESTION"); await input.press("Enter");
  await recoveryStarted.promise;
  // The sidebar lists the new conversation under the same default title; the header button comes first.
  await page.getByRole("button", { name: "New conversation", exact: true }).first().click();
  await input.fill("NEW_QUESTION"); await input.press("Enter");
  await nextStarted.promise;
  const response = page.waitForResponse(response => new URL(response.url()).pathname === `/api/conversations/${oldId}/status`);
  recovery.resolve(); await (await response).finished(); await rendered(page);
  assert.equal(await page.getByText("OLD_QUESTION", { exact: true }).count(), 0);
  // The composer also keeps the text until the server accepts it, so count the transcript heading.
  assert.equal(await page.getByRole("heading", { name: "NEW_QUESTION", exact: true }).count(), 1);
  assert.equal(await input.isDisabled(), true);
  assert.notEqual(oldId, newId);
  next.resolve(); await page.getByText("NEW_ANSWER", { exact: true }).waitFor();
  await record(page, "conversation-recovery-isolation");
});

test("conversation switching isolates delayed completion and subsequent questions", async t => {
  const { context, page } = await fixturePage(t);
  const b = await (await context.request.post(`${base}/api/conversations`, { data: { title: "Conversation B" } })).json();
  const held = deferred(), started = deferred();
  let firstId, nextId, count = 0;
  await page.route("**/api/query/stream", async route => {
    const request = route.request().postDataJSON();
    const first = ++count === 1;
    if (first) { firstId = request.conversation_id; started.resolve(); await held.promise; }
    else nextId = request.conversation_id;
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: "data: " + JSON.stringify({
      type: "complete", answer: first ? "ANSWER_FROM_A" : "ANSWER_FROM_B", sources: [], confidence: 0,
      finalization: { disposition: "unaudited", complete: false },
    }) + "\n\n" });
  });
  t.after(() => held.resolve());
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: "Conversation B", exact: true }).waitFor();
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("QUESTION_FOR_A");
  await input.press("Enter");
  await started.promise;
  assert.notEqual(firstId, b.id);
  await page.getByRole("button", { name: "Conversation B", exact: true }).click();
  await page.getByText("QUESTION_FOR_A", { exact: true }).waitFor({ state: "hidden" });
  const response = page.waitForResponse("**/api/query/stream");
  held.resolve();
  await (await response).finished();
  await rendered(page);
  assert.equal(await page.getByText("ANSWER_FROM_A", { exact: true }).count(), 0);
  await input.fill("QUESTION_FOR_B");
  await input.press("Enter");
  await page.getByText("ANSWER_FROM_B", { exact: true }).waitFor();
  assert.equal(nextId, b.id);
  assert.equal(await page.getByText("ANSWER_FROM_A", { exact: true }).count(), 0);
  await record(page, "conversation-switch");
});

test("restored zero-score answers retain their level and copy control without a recorded duration", async t => {
  const { context, page } = await fixturePage(t);
  const saved = await (await context.request.post(`${base}/api/conversations`, { data: { title: "Saved unverified answer" } })).json();
  await page.route(`**/api/conversations/${saved.id}`, route => route.fulfill({ json: {
    ...saved, messages: [{ role: "assistant", content: "Source support could not be verified.", confidence: 0 }],
  } }));
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: saved.title, exact: true }).click();
  await page.getByText("Source support could not be verified.", { exact: true }).waitFor();
  await page.getByRole("img", { name: "Evidence low", exact: true }).waitFor();
  assert.equal(await page.getByRole("button", { name: "Copy answer", exact: true }).isVisible(), true);
  assert.equal(await page.getByText("0", { exact: true }).count(), 0);
  await record(page, "restored-zero-score");
});

for (const batch of [false, true]) test(`${batch ? "batch" : "single"} reindex refreshes the current document view`, async t => {
  const { page } = await fixturePage(t);
  const held = deferred(), started = deferred();
  await page.route("**/api/reindex/101", route => route.fulfill({ json: { task_id: "held-reindex", status: "started" } }));
  await page.route("**/api/task/held-reindex", async route => {
    started.resolve(); await held.promise;
    await route.fulfill({ json: { status: "completed", result: { processed: 1, errors: 0 } } });
  });
  t.after(() => held.resolve());
  await page.goto(`${base}/documents`);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const row = page.getByRole("row").filter({ hasText: "January premium statement" });
  if (batch) {
    await row.getByRole("checkbox").click();
    await page.getByRole("button", { name: "Reindex 1", exact: true }).click();
    await page.getByRole("alertdialog").getByRole("button", { name: "Reindex", exact: true }).click();
  } else await row.getByRole("button", { name: "Reindex document 101", exact: true }).click();
  await started.promise;
  const input = page.getByRole("textbox", { name: "Search indexed documents" });
  await input.fill("Synthetic archive");
  await page.getByRole("button", { name: "Search documents", exact: true }).click();
  await page.getByText("301 matching indexed documents", { exact: true }).waitFor();
  await page.getByRole("button", { name: "Invoice 151", exact: true }).click();
  await page.getByText("151 matching indexed documents", { exact: true }).waitFor();
  await page.getByRole("button", { name: "Next page", exact: true }).first().click();
  await page.getByText("2 / 7", { exact: true }).waitFor();
  // The cursor renders before the page request commits its rows. Capture the
  // actual second page, not the previous rows while its effect is still pending.
  await page.getByRole("row").filter({ hasText: "Synthetic archive 050" }).waitFor();
  const before = await page.getByRole("row").allTextContents();
  const refreshed = page.waitForResponse(response => new URL(response.url()).pathname === "/api/documents");
  held.resolve();
  const response = await refreshed;
  await response.finished(); await rendered(page);
  const url = new URL(response.url());
  assert.equal(url.searchParams.get("q"), "Synthetic archive");
  assert.equal(url.searchParams.get("doc_type"), "invoice");
  assert.equal(url.searchParams.get("offset"), "25");
  assert.deepEqual(await page.getByRole("row").allTextContents(), before);
  await record(page, `document-${batch ? "batch" : "single"}-refresh`);
});

const ownerCaption = "Rowan Vale: ";
const storedRecent = page => page.evaluate(() => JSON.parse(localStorage.getItem("graph-recent") ?? "[]").map(item => item.id));
// The search the page makes for its default entity, with the owner and its flags removed or every row dropped.
const searchWithout = (page, change) => page.route("**/api/graph/search?**", async route => {
  if (new URL(route.request().url()).searchParams.get("sort") !== "documents") return route.continue();
  const data = await (await route.fetch()).json();
  await route.fulfill({ json: change(data) });
});

test("the Graph tab opens the owner's graph at once, and Back leaves the Graph page", async t => {
  const { page } = await fixturePage(t);
  await page.goto(`${base}/documents`);
  await page.getByRole("link", { name: "Graph", exact: true }).first().click();
  // One history entry: the chosen focus replaces /graph.
  await page.waitForURL(url => url.pathname === "/graph" && url.search === "?focus=nb-rowan");
  await page.getByText(ownerCaption, { exact: false }).first().waitFor();
  await page.locator("canvas").first().waitFor({ state: "visible" });
  const search = page.getByRole("combobox", { name: "Search entities", exact: true });
  assert.equal(await search.evaluate(element => element === document.activeElement), false, "The search box does not take focus");
  assert.equal(await search.getAttribute("aria-expanded"), "false");
  await page.goBack();
  await page.waitForURL(url => url.pathname === "/documents");
  await record(page, "graph-opens-owner");
});

test("/graph opens the last entity in Recent, and a stale one is removed before the owner opens", async t => {
  const { page } = await fixturePage(t);
  await page.goto(`${base}/documents`);
  await page.evaluate(() => localStorage.setItem("graph-recent", JSON.stringify([
    { id: "nb-money-0", name: "Harbor Mutual Insurance", label: "Organization", documents: 10 }])));
  await page.goto(`${base}/graph`);
  await page.waitForURL(url => url.search === "?focus=nb-money-0");
  await page.getByText("Harbor Mutual Insurance: ", { exact: false }).first().waitFor();
  await page.evaluate(() => localStorage.setItem("graph-recent", JSON.stringify([
    { id: "removed-entity", name: "Merged away", label: "Person", documents: 1 },
    { id: "nb-money-0", name: "Harbor Mutual Insurance", label: "Organization", documents: 10 }])));
  await page.goto(`${base}/graph`);
  await page.waitForURL(url => url.search === "?focus=nb-rowan");
  await page.getByText(ownerCaption, { exact: false }).first().waitFor();
  assert.deepEqual(await storedRecent(page), ["nb-rowan", "nb-money-0"]);
});

test("without an owner /graph opens the first Most connected entity, and an empty archive shows search", async t => {
  const { page } = await fixturePage(t);
  // An archive where the owner rule finds no one: no owner, no flags, and no Rowan Vale.
  await searchWithout(page, data => ({ ...data, owner: null, results: data.results
    .filter(row => row.properties.name !== "Rowan Vale").map(row => ({ ...row, is_owner: false, owner_match: false })) }));
  await page.goto(`${base}/graph`);
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy");
  await page.getByText("Lakeshore Pharmacy: 5 links", { exact: false }).waitFor();

  await page.unrouteAll({ behavior: "wait" });
  let fail = true;
  await page.route("**/api/graph/search?**", route => route.fulfill(fail
    ? { status: 503, json: { detail: "Synthetic graph search failure" } }
    : { json: { query: "", owner: null, total: 0, offset: 0, limit: 20, has_more: false, results: [] } }));
  await page.evaluate(() => localStorage.clear());
  await page.goto(`${base}/graph`);
  await page.getByRole("alert").filter({ hasText: "Synthetic graph search failure" }).waitFor();
  fail = false;
  await page.getByRole("button", { name: "Retry", exact: true }).click();
  await page.getByText("No entities yet.", { exact: true }).waitFor();
  assert.equal(new URL(page.url()).search, "");
  await page.getByRole("combobox", { name: "Search entities", exact: true }).waitFor();
  assert.equal(await page.locator("canvas").count(), 0);
  assert.equal(await page.locator("h1").count(), 1);
  await record(page, "graph-empty-archive");
});

test("Graph opens and fills entity lists even when the first page contains only document references", async t => {
  const { page } = await fixturePage(t);
  const pages = [];
  await page.route("**/api/graph/search?**", route => {
    const params = new URL(route.request().url()).searchParams;
    const offset = Number(params.get("offset"));
    const limit = Number(params.get("limit"));
    const browsing = params.get("sort") === "documents";
    pages.push([browsing, offset]);
    const refs = Array.from({ length: 20 }, (_, i) => ({
      labels: i % 2 ? ["DocumentRef"] : ["Person", "DocumentRef"], properties: { uuid: "ref-" + i, name: "Lake file" }
    }));
    const entities = [{ labels: ["Organization"], properties: { uuid: "nb-pharmacy", name: "Lakeshore Pharmacy" } },
      ...Array.from({ length: 12 }, (_, i) => ({ labels: ["Person"], properties: { uuid: "p-" + i, name: "Lake " + i } }))];
    const rows = [...refs, ...entities];
    return route.fulfill({ json: { results: rows.slice(offset, offset + limit), owner: null, has_more: offset + limit < rows.length } });
  });
  await page.goto(`${base}/graph`);
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy", { timeout: 5000 });
  const search = page.getByRole("combobox", { name: "Search entities" });
  await search.focus();
  const most = page.getByRole("group", { name: "Most connected" });
  await most.getByRole("option").first().waitFor();
  assert.equal(await most.getByRole("option").count(), 10);
  await search.fill("Lake");
  await page.getByRole("listbox", { name: "8 results" }).waitFor();
  assert.ok(await page.getByRole("option", { name: /^Lakeshore Pharmacy/ }).count());
  assert.equal(await page.getByRole("option", { name: /^Lake file/ }).count(), 0);
  assert.ok(pages.some(([browse, offset]) => browse && offset > 0));
  assert.ok(pages.some(([browse, offset]) => !browse && offset > 0));
  await page.getByRole("button", { name: "Next matches" }).click();
  await page.getByRole("listbox", { name: "5 results" }).waitFor();
  await page.getByRole("option", { name: /^Lake 11/ }).waitFor();
  await search.press("PageUp");
  await page.getByRole("option", { name: /^Lakeshore Pharmacy/ }).waitFor();
  await search.press("PageDown");
  await page.getByRole("option", { name: /^Lake 11/ }).waitFor();
  await page.getByRole("button", { name: "Previous matches" }).click();
  await page.getByRole("option", { name: /^Lakeshore Pharmacy/ }).waitFor();
});

test("the header search lists Recent and Most connected when empty, and a choice keeps the view", async t => {
  const { context, page } = await fixturePage(t);
  await page.goto(`${base}/graph?focus=nb-money-0`);
  await page.getByText("Harbor Mutual Insurance: ", { exact: false }).first().waitFor();
  await page.goto(`${base}/graph?focus=nb-rowan&view=table`);
  await page.getByRole("table", { name: "Links of Rowan Vale" }).waitFor();
  const search = page.getByRole("combobox", { name: "Search entities", exact: true });
  // "/" focuses the search box without typing a slash.
  await page.locator("h1").click();
  await page.keyboard.press("/");
  assert.ok(await search.evaluate(element => element === document.activeElement), "/ focuses the search box");
  assert.equal(await search.inputValue(), "");
  const list = page.getByRole("listbox", { name: "Recent and most connected entities", exact: true });
  const most = list.getByRole("group", { name: "Most connected", exact: true });
  await most.getByRole("option").first().waitFor();
  const recent = await list.getByRole("group", { name: "Recent", exact: true }).getByRole("option").allTextContents();
  assert.deepEqual(recent.map(text => text.match(/^(Rowan Vale|Harbor Mutual Insurance)/)?.[0]), ["Rowan Vale", "Harbor Mutual Insurance"]);
  // The server lists the owner first and flags it with its other matches; Most connected leaves all of them out.
  const ranked = await (await context.request.get(`${base}/api/graph/search?q=&sort=documents&exclude_documents=1&limit=11`)).json();
  assert.equal(ranked.owner, "nb-rowan");
  assert.equal(ranked.results[0].is_owner, true);
  assert.deepEqual(ranked.results.filter(row => row.owner_match).map(row => row.properties.name), ["Rowan Vale", "Rowan Vale"]);
  const rows = await most.getByRole("option").allTextContents();
  assert.equal(rows.length, 10);
  assert.ok(!rows.some(row => row.includes("Rowan Vale")), `Neither the owner nor its other matches is listed: ${rows}`);
  assert.match(rows[0], /^Lakeshore Pharmacy.*120 documents$/);
  await record(page, "graph-search-empty");
  await page.keyboard.press("Tab");
  assert.ok(await list.evaluate(element => element === document.activeElement), "The scrollable list accepts keyboard focus");
  await page.keyboard.press("End");
  assert.equal(await list.getAttribute("aria-activedescendant"), await most.getByRole("option").last().getAttribute("id"));
  await page.keyboard.press("Home");
  assert.equal(await list.getAttribute("aria-activedescendant"), await list.getByRole("option").first().getAttribute("id"));
  await page.keyboard.press("Escape");
  assert.ok(await search.evaluate(element => element === document.activeElement), "Escape returns focus to search");
  assert.equal(await search.getAttribute("aria-expanded"), "false");
  assert.match(page.url(), /\/graph\?focus=nb-rowan&view=table$/);
  await page.keyboard.press("ArrowDown");
  await most.getByRole("option", { name: /^Lakeshore Pharmacy/ }).click();
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy&view=table");
  await page.getByRole("table", { name: "Links of Lakeshore Pharmacy" }).waitFor();
  await page.goBack();
  await page.waitForURL(url => url.search === "?focus=nb-rowan&view=table");
  // In Paths a choice becomes the start of the path and keeps the other end.
  await page.goto(`${base}/graph?focus=nb-money-0&view=path&a=nb-money-0&b=nb-places-1`);
  await search.fill("lake");
  await page.getByRole("option", { name: /^Lakeshore Pharmacy/ }).click();
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy&view=path&a=nb-pharmacy&b=nb-places-1");
  // Back restores the search text with its address, even for the same focus.
  await page.goto(`${base}/graph?focus=nb-pharmacy&q=Lakeshore`);
  await page.getByRole("option", { name: /^Lakeshore Pharmacy/ }).click();
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy");
  assert.equal(await search.inputValue(), "");
  await page.goBack();
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy&q=Lakeshore");
  assert.equal(await search.inputValue(), "Lakeshore");
});

test("two characters show at most 8 entities grouped by kind, without documents, and Enter opens the first", async t => {
  const { context, page } = await fixturePage(t);
  // The same text matches indexed documents in the default search.
  const all = await (await context.request.get(`${base}/api/graph/search?q=ar&limit=50`)).json();
  assert.ok(all.results.some(row => row.labels.includes("Document")));
  await page.goto(`${base}/graph`);
  await page.waitForURL(url => url.search === "?focus=nb-rowan");
  const search = page.getByRole("combobox", { name: "Search entities", exact: true });
  await search.fill("ar");
  const list = page.getByRole("listbox", { name: "8 results", exact: true });
  await list.waitFor();
  assert.equal(await search.getAttribute("aria-expanded"), "true");
  const groups = await list.getByRole("group").evaluateAll(groups => groups.map(group => [
    group.getAttribute("aria-labelledby") && document.getElementById(group.getAttribute("aria-labelledby")).textContent,
    [...group.querySelectorAll('[role="option"]')].length]));
  assert.deepEqual(groups, [["Organizations", 5], ["Health", 1], ["Things", 2]]);
  const options = await list.getByRole("option").allTextContents();
  assert.ok(!options.some(text => /Synthetic archive|statement/i.test(text)), `No documents: ${options}`);
  assert.match(options[0], /^Harbor Mutual InsuranceOrganization10 documents$/);
  assert.equal(await list.locator("mark").first().textContent(), "ar");
  await page.keyboard.press("ArrowDown");
  assert.equal(await list.getByRole("option", { selected: true }).textContent(), options[1]);
  await page.keyboard.press("ArrowUp");
  await record(page, "graph-typeahead");
  await search.press("Enter");
  await page.waitForURL(url => url.search === "?focus=nb-money-0");
  await page.getByText("Harbor Mutual Insurance: ", { exact: false }).first().waitFor();
  assert.deepEqual((await storedRecent(page)).slice(0, 2), ["nb-money-0", "nb-rowan"]);
  // A search choice is a history step.
  await page.goBack();
  await page.waitForURL(url => url.search === "?focus=nb-rowan");
});

test("a late search answer never replaces the results of newer text", async t => {
  const { page } = await fixturePage(t);
  const held = deferred();
  await page.route("**/api/graph/search?**", async route => {
    if (new URL(route.request().url()).searchParams.get("q") === "har") await held.promise;
    await route.continue();
  });
  t.after(() => held.resolve());
  await page.goto(`${base}/graph?focus=nb-rowan`);
  const search = page.getByRole("combobox", { name: "Search entities", exact: true });
  await search.fill("har");
  await page.waitForRequest(request => new URL(request.url()).searchParams.get("q") === "har");
  await search.fill("lake");
  await page.getByRole("option", { name: /Lakeshore Pharmacy/ }).waitFor();
  held.resolve(); await page.waitForLoadState("networkidle"); await rendered(page);
  assert.deepEqual(await page.getByRole("option").allTextContents(), ["Lakeshore PharmacyOrganization120 documents"]);
});

test("a graph URL with one exact name opens that entity, and other text opens the graph with its results", async t => {
  const { page } = await fixturePage(t);
  await page.goto(`${base}/graph?q=lakeshore%20PHARMACY`);
  await page.waitForURL(url => url.search === "?focus=nb-pharmacy");
  await page.getByText("Lakeshore Pharmacy: 5 links", { exact: false }).waitFor();
  await page.goto(`${base}/graph?q=Port%20Ellery`);
  // Two results contain the text, but only one name equals it.
  await page.waitForURL(url => url.search === "?focus=nb-places-1");
  await page.getByText("Port Ellery: ", { exact: false }).first().waitFor();
  // Without Recent, other text opens the owner's graph with the results listed.
  await page.evaluate(() => localStorage.clear());
  await page.goto(`${base}/graph?q=Parties%20fixture`);
  await page.waitForURL(url => url.search === "?focus=nb-rowan&q=Parties+fixture");
  const search = page.getByRole("combobox", { name: "Search entities", exact: true });
  await page.getByRole("listbox", { name: "8 results", exact: true }).waitFor();
  assert.equal(await search.inputValue(), "Parties fixture");
  await page.getByText(ownerCaption, { exact: false }).first().waitFor();
  await search.fill("unmatched-entity");
  await page.getByText("No match for ‘unmatched-entity’.", { exact: true }).waitFor();
  // The link stays reachable from the keyboard.
  await search.press("Tab");
  assert.equal(await page.locator(":focus").textContent(), "Search documents instead");
  assert.equal(await page.getByRole("link", { name: "Search documents instead", exact: true }).getAttribute("href"),
    "/documents?q=unmatched-entity");
});

test("an exact name opens ahead of many partial matches, but a duplicate keeps the choices open", async t => {
  const { page } = await fixturePage(t);
  const name = "Lakeshore Pharmacy";
  const rows = [name, ...Array.from({ length: 24 }, (_, index) => name + " " + index)];
  await page.route("**/api/graph/search?**", route => {
    const params = new URL(route.request().url()).searchParams;
    if (params.get("q") !== name) return route.continue();
    const limit = Number(params.get("limit"));
    return route.fulfill({ json: {
      results: rows.slice(0, limit).map((value, i) => ({
        labels: ["Organization"], properties: { name: value, uuid: i ? "other-" + i : "nb-pharmacy" },
      })),
      has_more: rows.length > limit,
    } });
  });
  const url = base + "/graph?q=" + encodeURIComponent(name);
  await page.goto(url);
  await page.waitForURL(url => url.searchParams.has("focus"));
  assert.equal(new URL(page.url()).search, "?focus=nb-pharmacy");
  await page.getByText("Lakeshore Pharmacy: 5 links", { exact: false }).waitFor();
  await page.evaluate(() => localStorage.removeItem("graph-recent"));
  rows[1] = name;
  await page.goto(url);
  await page.waitForURL(url => url.searchParams.has("focus"));
  assert.equal(new URL(page.url()).search, "?focus=nb-rowan&q=Lakeshore+Pharmacy");
  await page.getByRole("option", { name: /Lakeshore Pharmacy/ }).nth(1).waitFor();
});

test("snapshot-rejected SSE answers do not display obsolete supported claims", async t => {
  const { page } = await fixturePage(t);
  const warning = "The document index changed. Retry after indexing finishes.";
  await page.route("**/api/query/stream", route => route.fulfill({
    status: 200,
    contentType: "text/event-stream",
    body: "data: " + JSON.stringify({
      type: "complete", answer: warning, confidence: 0, sources: [],
      verification: { status: "corpus_changed", supported_claims: [], missing_evidence: ["Stable source index required."] },
      finalization: { disposition: "corpus_changed", complete: false, cited_document_ids: [] },
      // Older persisted payloads can still contain a superseded diagnostic ledger.
      claim_ledger: { claims: [{ claim: "Obsolete premium is $321.", status: "supported" }] },
      source_summary: { verification_status: "corpus_changed", claim_summary: { supported: 1 } },
    }) + "\n\n",
  }));
  await page.goto(`${base}/query`);
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("Recorded premium during reindex?");
  await input.press("Enter");
  await page.getByText("The document index changed during the check. Ask again after indexing finishes.", { exact: true }).waitFor();
  assert.equal(await page.getByText(warning, { exact: true }).count(), 0);
  assert.equal(await page.getByText("Obsolete premium is $321.", { exact: true }).count(), 0);
  assert.equal(await page.getByText("supported", { exact: true }).count(), 0);
  assert.equal(await page.getByText("supported: 1", { exact: true }).count(), 0);
  await record(page, "snapshot-invalidated-claims");
});


test("failed catalog searches do not claim an empty result or reuse old totals", async t => {
  const { page } = await fixturePage(t);
  await page.goto(`${base}/documents`);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  await page.getByRole("textbox", { name: "Search indexed documents" }).fill("fixture-error");
  await page.getByRole("button", { name: "Search documents", exact: true }).click();
  await page.getByRole("alert").filter({ hasText: "Synthetic document search failure" }).waitFor();
  assert.equal(await page.getByText(/303 matching indexed documents/).count(), 0);
  assert.equal(await page.getByRole("button", { name: "Invoice 151", exact: true }).count(), 0);
  assert.equal(await page.getByText("No documents match these filters.", { exact: true }).count(), 0);
  assert.equal(await page.getByRole("button", { name: "Next page", exact: true }).count(), 0);
  await page.getByRole("textbox", { name: "Search indexed documents" }).fill("January");
  await page.getByRole("button", { name: "Search documents", exact: true }).click();
  await page.getByText("1 matching indexed documents", { exact: true }).waitFor();
  await page.getByRole("link", { name: "January premium statement", exact: true }).waitFor();
  await record(page, "catalog-search-error-recovery");
});


test("all navigation and theme controls remain visible on narrow phones", async t => {
  const { page } = await fixturePage(t);
  await page.setViewportSize({ width: 320, height: 740 });
  await page.goto(`${base}/query`);
  for (const name of ["Ask", "Documents", "Graph", "Entities", "More"]) {
    const control = page.getByRole(name === "More" ? "button" : "link", { name, exact: true });
    const box = await control.boundingBox();
    assert.ok(box && box.x >= 0 && box.x + box.width <= 320, `${name} must fit inside the viewport`);
  }
  await page.getByRole("button", { name: "More", exact: true }).click();
  const before = await page.locator("html").getAttribute("class");
  await page.getByRole("button", { name: "Toggle theme", exact: true }).click();
  await rendered(page);
  assert.notEqual(await page.locator("html").getAttribute("class"), before);
  await record(page, "narrow-phone-navigation");
});


test("verified partial history keeps its notice, ledger, timeline and source across restoration and mobile", async t => {
  const { context, page } = await fixturePage(t);
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: "Timeline", exact: true }).click();
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("Show partial recorded history"); await input.press("Enter");
  const notice = page.getByTestId("verdict").filter({ hasText: "Partial" });
  await notice.waitFor();
  assert.ok((await notice.innerText()).includes("1 of 2 claims was left out"));
  await page.getByRole("button", { name: "Claim table 1 claim, 1 left out", exact: true }).waitFor();
  await page.getByText("Dates in verified observations (1)", { exact: true }).waitFor();
  assert.equal(await page.getByText("0%", { exact: true }).count(), 0);
  assert.equal(await page.getByText("$999", { exact: true }).count(), 0);
  await record(page, "verified-partial-history");
  const conversations = await (await context.request.get(`${base}/api/conversations`)).json();
  const saved = await (await context.request.get(`${base}/api/conversations/${conversations[0].id}`)).json();
  const assistant = saved.messages.find(message => message.role === "assistant");
  assert.equal(assistant.finalization.complete, false);
  assert.equal(assistant.finalization.answer_verified, true);
  assert.equal(assistant.verification.partial.omitted_count, 1);
  assert.equal(assistant.claim_ledger.unitization, 'observations_v1');
  assert.equal(assistant.claim_ledger.claims.length, 1);
  assert.match(assistant.claim_ledger.claims[0].claim, /\$25\. The amount is labeled as a premium\./);
  await page.reload();
  await page.getByRole("button", { name: saved.title, exact: true }).click();
  await notice.waitFor();
  await page.getByText("Dates in verified observations (1)", { exact: true }).waitFor();
  await page.getByRole("button", { name: /January premium statement/ }).last().click();
  const source = page.getByRole("dialog");
  await source.waitFor();
  assert.ok((await source.innerText()).includes("January statement: the premium is $25."));
  await page.screenshot({ path: `${artifacts}/verified-partial-source.png`, fullPage: true, animations: "disabled" });
  await page.keyboard.press("Escape");
  await page.setViewportSize({ width: 390, height: 844 });
  await notice.scrollIntoViewIfNeeded();
  assert.equal(await notice.isVisible(), true);
  assert.ok((await page.evaluate(() => document.documentElement.scrollWidth)) <= 390);
  await record(page, "verified-partial-mobile");
});


test("all date observations stay accessible on mobile and in restored history", async t => {
  const { context, page } = await fixturePage(t);
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: "Timeline", exact: true }).click();
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("Show many dates"); await input.press("Enter");
  const dates = page.getByRole("region", { name: "Dates in verified observations", exact: true });
  await dates.waitFor();
  assert.equal(await dates.getByRole("article").count(), 8);
  const last = dates.getByRole("article", { name: "Date mention 8", exact: true });
  await last.scrollIntoViewIfNeeded();
  assert.match(await last.innerText(), /invoice 8.*January 8, 2026/);
  assert.match(await last.innerText(), /request does not confirm completed service/);
  await page.setViewportSize({ width: 390, height: 844 });
  await last.scrollIntoViewIfNeeded();
  assert.ok(await last.isVisible());
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await record(page, "all-date-observations-mobile");
  await last.getByRole("button", { name: "January premium statement", exact: true }).click();
  await page.getByRole("dialog").waitFor();
  await page.keyboard.press("Escape");
  await last.getByRole("link", { name: "Read in the full answer", exact: true }).click();
  assert.ok(await page.locator("#answer-1").isVisible());
  await page.setViewportSize({ width: 1440, height: 1000 });
  const conversations = await (await context.request.get(`${base}/api/conversations`)).json();
  await page.reload();
  await page.getByRole("button", { name: conversations[0].title, exact: true }).click();
  await dates.waitFor();
  assert.equal(await dates.getByRole("article").count(), 8);
  await record(page, "all-date-observations-restored");
});

test("legacy timeline prose is not displayed as verified dates", async t => {
  const { context, page } = await fixturePage(t);
  const saved = await (await context.request.post(`${base}/api/conversations`, { data: { title: "Legacy dated answer" } })).json();
  await page.route(`**/api/conversations/${saved.id}`, route => route.fulfill({ json: {
    ...saved, messages: [{ role: "assistant", content: "The source records a service request.",
      timeline_events: [{ date: "2026-01-01", title: "Unsupported service completion" }] }],
  } }));
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: saved.title, exact: true }).click();
  await page.getByText("Timeline unavailable for this answer.", { exact: true }).waitFor();
  assert.equal(await page.getByText("Unsupported service completion", { exact: true }).count(), 0);
  await record(page, "legacy-timeline-unavailable");
});

for (const [question, status, count] of [
  ["Show complete coverage", "Requested aspects answered", "2 of 2 requested aspects answered"],
  ["Show partial coverage", "Partly answered", "1 of 2 requested aspects answered"],
  ["Show unavailable coverage", "Coverage unavailable", "no complete coverage assessment"],
  ["Show source gap coverage", "Partly answered", "Some source information may be missing"],
  ["Show unfinished source check coverage", "Coverage unavailable", "check for missing source information could not finish"],
]) {
  test(`question coverage stays separate from source support: ${status}`, async t => {
    const { context, page } = await fixturePage(t);
    await page.goto(`${base}/query`);
    const input = page.getByPlaceholder("Ask a question...");
    await input.fill(question); await input.press("Enter");
    const coverage = page.getByRole("region", { name: "Question coverage" });
    await coverage.waitFor();
    assert.ok((await coverage.innerText()).includes(status));
    assert.ok((await coverage.innerText()).includes(count));
    await page.getByRole("button", { name: "How this was checked", exact: true }).waitFor();
    assert.equal(await page.getByText(/medium trust.*65%/).count(), 0);
    const conversations = await (await context.request.get(`${base}/api/conversations`)).json();
    const saved = await (await context.request.get(`${base}/api/conversations/${conversations[0].id}`)).json();
    await page.reload();
    await page.getByRole("button", { name: saved.title, exact: true }).click();
    await coverage.waitFor();
    assert.ok((await coverage.innerText()).includes(count));
    await page.setViewportSize({ width: 390, height: 844 });
    await coverage.scrollIntoViewIfNeeded();
    assert.ok((await page.evaluate(() => document.documentElement.scrollWidth)) <= 390);
    await record(page, question.toLowerCase().replaceAll(" ", "-"));
  });
}

test("invalid saved verification preserves text without positive certification panels", async t => {
  const { context, page } = await fixturePage(t);
  const saved = await (await context.request.post(`${base}/api/conversations`, { data: { title: "Invalid saved receipt" } })).json();
  await page.route(`**/api/conversations/${saved.id}`, route => route.fulfill({ json: {
    ...saved, messages: [{ role: "assistant", content: "Historical answer text retained for review.", confidence: 0,
      sources: [], claim_ledger: { claims: [], summary: {} },
      finalization: { pipeline_version: "question-evidence-v1", answer_verified: false, complete: false,
        disposition: "stored_binding_unavailable", question_coverage: { status: "unavailable", complete: false, requirements: [] } },
      verification: { status: "unavailable", missing_evidence: ["Saved verification could not be validated."] },
      source_summary: { verification_status: "unavailable", audit_status: "unavailable", trust_score: 0,
        claim_summary: {}, trust_dimensions: {}, trust_reasons: [], evidence_coverage: {} },
    }],
  } }));
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: saved.title, exact: true }).click();
  await page.getByText("Historical answer text retained for review.", { exact: true }).waitFor();
  await page.getByText("Coverage unavailable", { exact: true }).waitFor();
  assert.equal(await page.getByText("supported", { exact: true }).count(), 0);
  assert.equal(await page.getByRole("button", { name: /^Claim table/ }).count(), 0);
  assert.equal(await page.getByText("All answer units have validated source references.", { exact: true }).count(), 0);
  assert.equal(await page.getByText("100%", { exact: true }).count(), 0);
  await record(page, "restored-invalid-receipt");
});

test("a whitespace-only graph URL does not search the archive", async t => {
  const { page } = await fixturePage(t);
  const searches = [];
  page.on("request", request => {
    if (new URL(request.url()).pathname === "/api/graph/search") searches.push(request.url());
  });
  await page.goto(`${base}/graph?q=%20%20`);
  await page.waitForURL(url => url.search === "?focus=nb-rowan");
  await page.getByText("Rowan Vale: ", { exact: false }).first().waitFor();
  await page.waitForLoadState("networkidle");
  // Only the empty-query list that picks the default entity is requested.
  assert.deepEqual(searches.map(url => new URL(url).searchParams.get("q")), [""]);
});
