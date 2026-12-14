import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";

const base = process.env.UI_TEST_BASE_URL || "http://127.0.0.1:3006";
const artifacts = process.env.UI_TEST_ARTIFACTS;
assert.ok(["127.0.0.1", "localhost"].includes(new URL(base).hostname));
let browser;
before(async () => {
  browser = await chromium.launch({ headless: true });
  if (artifacts) await mkdir(artifacts, { recursive: true });
});
after(async () => { await browser?.close(); });

async function fixturePage(t, viewport = { width: 1440, height: 1000 }) {
  const context = await browser.newContext({ viewport });
  t.after(() => context.close());
  const identity = await context.request.get(`${base}/api/_fixture`);
  assert.equal((await identity.json()).fixture, "paperless-accuracy-ui-v1");
  const healthy = await (await context.request.get(`${base}/api/status`)).json();
  const page = await context.newPage();
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.clock.install();
  return { page, healthy };
}

const summaryText = "The archive holds 303 documents and 122 entities.";
const freshness = {
  stale: true, paperless_documents: 310, indexed_documents: 303, missing_documents: 7,
  missing_embedding_documents: 2, modified_after_last_sync_documents: 1, last_sync: "2026-09-04T12:00:00+00:00",
  latest_paperless_title: "Synthetic late arrival", latest_paperless_modified: "2026-09-04T11:30:00+00:00",
  latest_paperless_id: 9400, last_failed_extraction: null,
  drift: {
    sample_limit: 20, extra_in_graph: [], extra_embeddings: [], missing_hashes: [], extra_hashes: [],
    missing_from_graph: [{ id: 9400, title: "Synthetic late arrival" }],
    missing_embeddings: [{ id: 9401, title: "Synthetic unembedded" }],
    modified_after_last_sync: [{ id: 9402, title: "Synthetic edit" }],
  },
};

/** The page scrolls inside its own container, not the window. */
const pageScroll = page => page.getByRole("heading", { level: 1 }).evaluate(element => {
  while (element && getComputedStyle(element).overflowY !== "auto") element = element.parentElement;
  return element ? { top: element.scrollTop, room: element.scrollHeight - element.clientHeight } : null;
});

const health = page => page.getByRole("complementary", { name: "App navigation" }).getByRole("status");
const navigate = (page, label) => page.getByRole("navigation", { name: "Main" }).getByRole("link", { name: label, exact: true }).click();
/** Make the page believe its tab is hidden or visible again. */
const setTabHidden = (page, hidden) => page.evaluate(hidden => {
  Object.defineProperty(document, "hidden", { configurable: true, get: () => hidden });
  document.dispatchEvent(new Event("visibilitychange"));
}, hidden);
/** Wait until the page has made `count` status requests, then confirm no extra one follows. */
async function settle(page, requests, count) {
  const deadline = Date.now() + 5000;
  while (requests.length < count && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 50));
  await new Promise(resolve => setTimeout(resolve, 500));
  assert.equal(requests.length, count);
}

for (const error of ["paperless down", ""]) test(`degraded first load shows ${error || "fallback"} and retry recovers`, async t => {
  const { page, healthy } = await fixturePage(t);
  let response = { status: "degraded", error };
  await page.route("**/api/status", route => route.fulfill({ json: response }));
  await page.goto(base);
  await page.getByText(error || "Backend degraded", { exact: true }).waitFor();
  assert.equal(await page.getByRole("heading", { name: "Status", exact: true }).count(), 1);
  response = healthy;
  await page.getByRole("button", { name: "Retry", exact: true }).click();
  await page.getByRole("heading", { name: "Status", exact: true }).waitFor();
  await page.getByText("The status could not be loaded.", { exact: true }).waitFor({ state: "hidden" });
  assert.equal(await page.getByText(error || "Backend degraded", { exact: true }).count(), 0);
});

for (const failure of ["degraded", "http", "network"]) test(`${failure} poll warns about retained counts and the next healthy poll clears it`, async t => {
  const { page, healthy } = await fixturePage(t);
  let fail = false;
  await page.route("**/api/status", route => {
    if (!fail) return route.fulfill({ json: healthy });
    if (failure === "network") return route.abort("failed");
    if (failure === "http") return route.fulfill({ status: 503, json: { detail: "status unavailable" } });
    return route.fulfill({ json: { status: "degraded", error: "paperless down" } });
  });
  await page.goto(base);
  const summary = page.getByText(summaryText, { exact: false });
  await summary.waitFor();
  fail = true;
  await page.clock.fastForward(10000);
  const warning = page.getByRole("alert").filter({ hasText: "Showing the last successful status" });
  await warning.waitFor();
  assert.match(await warning.innerText(), /Showing the last successful status/);
  if (failure === "degraded") assert.match(await warning.innerText(), /paperless down/);
  if (failure === "http") assert.match(await warning.innerText(), /503 status unavailable/);
  assert.equal(await summary.isVisible(), true);
  await health(page).getByText("Backend down", { exact: true }).waitFor();
  if (artifacts) await page.screenshot({ path: `${artifacts}/${failure}-poll.png`, fullPage: true });
  fail = false;
  await page.clock.fastForward(10000);
  await warning.waitFor({ state: "hidden" });
  await health(page).getByText("Backend up", { exact: true }).waitFor();
  assert.equal(await summary.isVisible(), true);
});

test("Status entry and coinciding polls share one status request with the sidebar (#250)", async t => {
  const { page, healthy } = await fixturePage(t);
  const requests = [];
  let response = healthy;
  await page.route("**/api/status", route => { requests.push(route); return route.fulfill({ json: response }); });
  await page.goto(base);
  await page.getByText(summaryText, { exact: false }).waitFor();
  assert.equal(await health(page).innerText(), "Backend up");
  await settle(page, requests, 1);
  // The page polls at 10, 20 and 30 seconds; the sidebar's 30-second poll joins the page's third one.
  for (const count of [2, 3, 4]) {
    await page.clock.runFor(10000);
    await settle(page, requests, count);
  }
  // Away from Status, only the sidebar polls, and its health still follows the backend.
  await navigate(page, "Hubs");
  await page.waitForURL(url => url.pathname === "/hubs");
  response = { status: "degraded", error: "paperless down" };
  await page.clock.runFor(30000);
  await settle(page, requests, 5);
  await health(page).getByText("Backend down", { exact: true }).waitFor();
});

test("entering Status joins the sidebar's request in flight, so no older reply can land after a newer one (#250)", async t => {
  const { page, healthy } = await fixturePage(t);
  const requests = [];
  const answers = [{ status: "degraded", error: "paperless down" }, healthy];
  await page.route("**/api/status", route => { requests.push(route); });
  const answer = index => requests[index].fulfill({ json: answers[index] });
  await page.goto(`${base}/hubs`);
  await settle(page, requests, 1);
  await navigate(page, "Status");
  await page.waitForURL(url => url.pathname === "/");
  // Entering Status while the sidebar's request is in flight joins it instead of racing it.
  await settle(page, requests, 1);
  await answer(0);
  await page.getByText("paperless down", { exact: true }).waitFor();
  await health(page).getByText("Backend down", { exact: true }).waitFor();
  // Recovery reaches both at the page's next poll.
  await page.clock.runFor(10000);
  await settle(page, requests, 2);
  await answer(1);
  await page.getByText(summaryText, { exact: false }).waitFor();
  await health(page).getByText("Backend up", { exact: true }).waitFor();
});

test("a slow status reply still lands, and a hung one is abandoned after 30 seconds (#250)", async t => {
  const { page, healthy } = await fixturePage(t);
  const requests = [];
  await page.route("**/api/status", route => { requests.push(route); if (requests.length > 2) return route.fulfill({ json: healthy }); });
  await page.goto(base);
  await settle(page, requests, 1);
  // The 10-second poll joins the slow first request, which answers at 15 seconds.
  await page.clock.runFor(15000);
  await settle(page, requests, 1);
  await requests[0].fulfill({ json: healthy });
  await page.getByText(summaryText, { exact: false }).waitFor();
  await health(page).getByText("Backend up", { exact: true }).waitFor();
  // The 20-second poll hangs. Polls join it until the deadline at 50 seconds; the 60-second poll starts a new request.
  await page.clock.runFor(5000);
  await settle(page, requests, 2);
  await page.clock.runFor(40000);
  await settle(page, requests, 3);
  await page.getByRole("alert").filter({ hasText: "Showing the last successful status" }).waitFor({ state: "hidden" });
  await health(page).getByText("Backend up", { exact: true }).waitFor();
});

test("a hidden tab makes no status requests, and returning makes one shared request that recovers the status (#72)", async t => {
  const { page, healthy } = await fixturePage(t);
  const requests = [];
  let response = healthy;
  await page.route("**/api/status", route => { requests.push(route); return route.fulfill({ json: response }); });
  await page.goto(base);
  await page.getByText(summaryText, { exact: false }).waitFor();
  await settle(page, requests, 1);
  const setHidden = hidden => setTabHidden(page, hidden);
  // A minute covers the page's 10-second polls and the sidebar's 30-second ones.
  await setHidden(true);
  await page.clock.runFor(60000);
  await settle(page, requests, 1);
  // The backend failed while the tab was hidden: returning shows it with one request for the page and the sidebar.
  response = { status: "degraded", error: "paperless down" };
  await setHidden(false);
  await settle(page, requests, 2);
  await page.getByText("paperless down", { exact: true }).waitFor();
  await health(page).getByText("Backend down", { exact: true }).waitFor();
  response = healthy;
  await page.clock.runFor(10000);
  await settle(page, requests, 3);
  await page.getByRole("alert").filter({ hasText: "Showing the last successful status" }).waitFor({ state: "hidden" });
  await health(page).getByText("Backend up", { exact: true }).waitFor();
});

test("a hidden tab stops polling a running task, and returning shows how it ended (#72)", async t => {
  const { page, healthy } = await fixturePage(t);
  healthy.active_tasks = { "running-sync": { status: "running", type: "sync" } };
  let taskStatus = "running", taskRequests = 0;
  await page.route("**/api/status", route => route.fulfill({ json: healthy }));
  await page.route("**/api/task/running-sync", route => {
    taskRequests++;
    return route.fulfill({ json: { status: taskStatus, total_docs: 10, processed: 1, skipped: 0, errors: 0 } });
  });
  await page.goto(base);
  await page.getByRole("button", { name: "Cancel", exact: true }).waitFor();
  const setHidden = hidden => setTabHidden(page, hidden);
  await setHidden(true);
  const before = taskRequests;
  await page.clock.runFor(30000);
  await new Promise(resolve => setTimeout(resolve, 500));
  assert.equal(taskRequests, before);
  taskStatus = "completed";
  await setHidden(false);
  await page.getByRole("button", { name: "Cancel", exact: true }).waitFor({ state: "hidden" });
  assert.equal(taskRequests, before + 1);
});

test("an expired comparison says how old it is, and Check again refreshes it (#72)", async t => {
  const { page, healthy } = await fixturePage(t);
  let status = { ...healthy, freshness: { ...freshness, stale: false, missing_documents: 0, refresh_due: true, age_seconds: 600 } };
  const forced = [];
  await page.route("**/api/status", route => route.fulfill({ json: status }));
  await page.route("**/api/freshness?force=true", route => {
    forced.push(route.request().url());
    status = { ...healthy, freshness: { ...status.freshness, refresh_due: false, age_seconds: 0 } };
    return route.fulfill({ json: status.freshness });
  });
  await page.goto(base);
  await page.getByText("Paperless was last compared with the index 10 minutes ago.", { exact: false }).waitFor();
  await page.getByRole("button", { name: "Check again", exact: true }).click();
  await page.getByRole("button", { name: "Check again", exact: true }).waitFor({ state: "hidden" });
  assert.equal(forced.length, 1);
});

test("a status poll that began before Check again cannot bring back the older comparison (#72)", async t => {
  const { page, healthy } = await fixturePage(t);
  const expired = { ...healthy, freshness: { ...freshness, stale: false, missing_documents: 0, refresh_due: true, age_seconds: 600, checked_at: "2026-09-04T12:00:00+00:00" } };
  const current = { ...expired.freshness, refresh_due: false, age_seconds: 0, checked_at: "2026-09-04T12:10:00+00:00" };
  let hold = false;
  const held = [];
  await page.route("**/api/status", route => hold ? held.push(route) : route.fulfill({ json: expired }));
  await page.route("**/api/freshness?force=true", route => route.fulfill({ json: current }));
  await page.goto(base);
  await page.getByRole("button", { name: "Check again", exact: true }).waitFor();
  hold = true;
  await page.clock.runFor(10000);
  for (const deadline = Date.now() + 5000; held.length < 1 && Date.now() < deadline;) await new Promise(resolve => setTimeout(resolve, 50));
  assert.equal(held.length, 1);
  await page.getByRole("button", { name: "Check again", exact: true }).click();
  await page.getByRole("button", { name: "Check again", exact: true }).waitFor({ state: "hidden" });
  // The late poll carries a different count, so seeing it proves the page applied that response.
  await held[0].fulfill({ json: { ...expired, graph: { ...expired.graph, documents: 999 } } });
  await page.getByText("The archive holds 999 documents", { exact: false }).waitFor();
  assert.equal(await page.getByRole("button", { name: "Check again", exact: true }).count(), 0);
});

test("a failed Check again says so without marking the status as old (#72)", async t => {
  const { page, healthy } = await fixturePage(t);
  const status = { ...healthy, freshness: { ...freshness, stale: false, missing_documents: 0, refresh_due: true, age_seconds: 600 } };
  await page.route("**/api/status", route => route.fulfill({ json: status }));
  await page.route("**/api/freshness?force=true", route => route.fulfill({ status: 502, json: { detail: "paperless down" } }));
  await page.goto(base);
  await page.getByRole("button", { name: "Check again", exact: true }).click();
  await page.getByText("API error: 502 paperless down", { exact: true }).waitFor();
  // The status itself is fine, so the page does not claim it is showing an old one.
  assert.equal(await page.getByText("Showing the last successful status", { exact: false }).count(), 0);
  assert.equal(await page.getByRole("button", { name: "Check again", exact: true }).isEnabled(), true);
});

test("a failed cancellation does not mark a healthy status as unavailable", async t => {
  const { page, healthy } = await fixturePage(t);
  healthy.active_tasks = { "running-sync": { status: "running", type: "sync" } };
  await page.route("**/api/status", route => route.fulfill({ json: healthy }));
  await page.route("**/api/task/running-sync", route => route.fulfill({ json: {
    status: "running", total_docs: 10, processed: 1, skipped: 0, errors: 0,
  } }));
  await page.route("**/api/task/running-sync/cancel", route => route.fulfill({
    status: 404, json: { detail: "Task no longer active" },
  }));
  await page.goto(base);
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await page.getByText("API error: 404 Task no longer active", { exact: true }).waitFor();
  assert.equal(await page.getByText("Showing the last successful status", { exact: false }).count(), 0);
});

test("a failed task says why: its message, else the error count it reported (#279)", async t => {
  const { page, healthy } = await fixturePage(t);
  healthy.active_tasks = { "failed-reindex": { status: "running", type: "reindex" } };
  await page.route("**/api/status", route => route.fulfill({ json: healthy }));
  const failed = { status: "failed", total_docs: 10, processed: 7, skipped: 0, errors: 0, result: { errors: 3 } };
  let task = failed;
  await page.route("**/api/task/failed-reindex", route => route.fulfill({ json: task }));
  await page.goto(base);
  await page.getByRole("alert").getByText("Task failed with 3 errors", { exact: true }).waitFor();
  // Post-processing errors are in the final count only, so the progress count (2) is not the whole story.
  task = { ...failed, errors: 2 };
  await page.reload();
  await page.getByRole("alert").getByText("Task failed with 3 errors", { exact: true }).waitFor();
  // An explicit error takes precedence over the count.
  task = { ...failed, error: "Synthetic reindex failure" };
  await page.reload();
  await page.getByRole("alert").getByText("Synthetic reindex failure", { exact: true }).waitFor();
});

test("on a phone, Sync new documents is inside the first screen even with the stale alert (#88)", async t => {
  const { page, healthy } = await fixturePage(t, { width: 390, height: 844 });
  await page.route("**/api/status", route => route.fulfill({ json: { ...healthy, freshness } }));
  await page.goto(base);
  await page.getByRole("alert").getByRole("button", { name: "Sync now", exact: true }).waitFor();
  const sync = await page.getByRole("button", { name: "Sync new documents", exact: true }).boundingBox();
  // The tab bar covers the bottom of the 844 px screen, so the button must end above it.
  const tabBar = await page.getByRole("navigation", { name: "Phone" }).boundingBox();
  assert.ok(sync.y >= 0 && sync.y + sync.height <= Math.min(844, tabBar.y), `Sync ends at ${sync.y + sync.height}`);
  if (artifacts) await page.screenshot({ path: `${artifacts}/phone-stale.png` });
});

test("a streaming task never scrolls the page, and its log follows only from the bottom", async t => {
  const { page, healthy } = await fixturePage(t, { width: 390, height: 844 });
  let polls = 0;
  await page.route("**/api/status", route => route.fulfill({ json: {
    ...healthy, active_tasks: { "streaming-sync": { status: "running", type: "sync" } },
  } }));
  await page.route("**/api/task/streaming-sync", route => {
    const done = ++polls * 6;
    return route.fulfill({ json: {
      status: "running", started: "2026-09-04T12:00:00+00:00", total_docs: 300, processed: done, skipped: 0, errors: 0,
      current_doc: `Synthetic archive ${done}`, elapsed_seconds: polls * 2, docs_per_minute: 180, estimated_remaining_seconds: 90,
      recent_results: Array.from({ length: done }, (_, index) => ({
        doc_id: 9000 + index, title: `Synthetic archive ${String(index).padStart(3, "0")}`, status: "processed", entities: 2,
      })),
    } });
  });
  await page.goto(base);
  await page.getByRole("progressbar").waitFor();
  const before = await pageScroll(page);
  assert.ok(before.room > 120, "The page must be taller than the screen for this check");
  await page.getByRole("heading", { level: 1 }).evaluate(element => {
    while (getComputedStyle(element).overflowY !== "auto") element = element.parentElement;
    element.scrollTop = 120;
  });
  for (let poll = 0; poll < 3; poll++) {
    const seen = polls;
    await page.clock.runFor(2000);
    await page.waitForFunction(count => document.querySelectorAll("[role=log] li").length >= count, (seen + 1) * 6);
  }
  await page.waitForTimeout(600);
  assert.equal((await pageScroll(page)).top, 120, "The page scrolled by itself");

  const log = page.getByRole("log", { name: "Sync log" });
  const position = () => log.evaluate(element => ({ top: element.scrollTop, bottom: element.scrollHeight - element.clientHeight }));
  const following = await position();
  assert.ok(following.bottom > 0 && Math.abs(following.top - following.bottom) <= 1, "The log follows new lines at the bottom");
  await log.evaluate(element => { element.scrollTop = 0; element.dispatchEvent(new Event("scroll")); });
  const seen = polls;
  await page.clock.runFor(2000);
  await page.waitForFunction(count => document.querySelectorAll("[role=log] li").length >= count, (seen + 1) * 6);
  assert.equal((await position()).top, 0, "The log moved while the reader was scrolled up");
  assert.equal((await pageScroll(page)).top, 120);
});

test("Full reindex opens a confirmation and starts nothing until confirmed", async t => {
  const { page } = await fixturePage(t);
  const posts = [];
  await page.route("**/api/reindex", route => { posts.push(route.request().url()); return route.fulfill({ json: { task_id: "", status: "noop" } }); });
  await page.goto(base);
  const reindex = page.getByRole("button", { name: "Full reindex", exact: true });
  await reindex.click();
  const dialog = page.getByRole("alertdialog", { name: "Reindex every document?" });
  await dialog.waitFor();
  assert.deepEqual(posts, []);
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  await dialog.waitFor({ state: "hidden" });
  assert.deepEqual(posts, []);
  assert.equal(await reindex.evaluate(element => element === document.activeElement), true);
});

test("the summary shows the final counts at once, with no count-up", async t => {
  const { page } = await fixturePage(t);
  await page.addInitScript(() => {
    window.__counts = new Set();
    new MutationObserver(() => {
      for (const match of document.documentElement.innerText.matchAll(/holds ([\d,]+) documents and ([\d,]+) entities/g)) window.__counts.add(match[0]);
    }).observe(document, { subtree: true, childList: true, characterData: true });
  });
  await page.goto(base);
  await page.getByText(summaryText, { exact: false }).waitFor();
  await page.clock.runFor(2500);
  assert.deepEqual(await page.evaluate(() => [...window.__counts]), ["holds 303 documents and 122 entities"]);
});

for (const [term, path] of [["Alex Example", "/graph"], ["synthetic unmatched question", "/query"]]) test(`the search box opens ${path} for "${term}"`, async t => {
  const { page } = await fixturePage(t);
  await page.goto(base);
  const asked = path === "/query" ? page.waitForRequest(request => request.url().endsWith("/api/query/stream")) : null;
  await page.getByRole("textbox", { name: "Search the knowledge graph" }).fill(term);
  await page.getByRole("textbox", { name: "Search the knowledge graph" }).press("Enter");
  await page.waitForURL(url => url.pathname === path);
  if (asked) assert.equal((await asked).postDataJSON().question, term);
});

test("the three columns show each saved answer's state and question, the duplicate count and the archive by type", async t => {
  const { page } = await fixturePage(t);
  assert.ok((await page.request.post(`${base}/api/_fixture/reset`)).ok());
  assert.ok((await page.request.post(`${base}/api/_fixture/saved-answers`)).ok());
  // Later suites expect no saved conversations.
  t.after(() => fetch(`${base}/api/_fixture/reset`, { method: "POST" }));
  await page.goto(base);
  const answers = page.getByRole("region", { name: "Recent answers" }).getByRole("listitem");
  await answers.first().waitFor();
  assert.deepEqual(await answers.allInnerTexts(), [
    "Not checked\nWhat premium does the January statement list?",
    "Not checked\nWhat premium does the January statement list?",
    "Verified\nWhat premium does the January statement list?",
  ]);
  assert.match(await page.getByRole("region", { name: "Possible duplicates" }).innerText(), /3 pairs to review/);
  const types = await page.getByRole("region", { name: "Archive by type" }).getByRole("listitem").allInnerTexts();
  assert.deepEqual(types.map(row => row.replace(/\s+/g, " ")), ["Invoice 151", "Medical 150", "Financial statement 1", "Insurance 1"]);
});

test("an unavailable graph search keeps the query on Status without sending it to Ask", async t => {
  const { page } = await fixturePage(t);
  const asked = [];
  page.on("request", request => { if (request.url().endsWith("/api/query/stream")) asked.push(request.url()); });
  const unavailable = route => route.fulfill({ status: 503, json: { detail: "Graph unavailable" } });
  await page.route("**/api/graph/search?*", unavailable);
  await page.goto(base);
  const input = page.getByRole("textbox", { name: "Search the knowledge graph" });
  await input.fill("Alex Example");
  await input.press("Enter");
  const failure = page.getByRole("alert").filter({ hasText: "The graph search failed" });
  await failure.or(page.locator("textarea")).first().waitFor();
  assert.equal(new URL(page.url()).pathname, "/");
  assert.equal(await input.inputValue(), "Alex Example");
  assert.deepEqual(asked, []);
  await page.unroute("**/api/graph/search?*", unavailable);
  await failure.getByRole("button", { name: "Retry" }).click();
  await page.waitForURL(url => url.pathname === "/graph");
});

test("a delayed first task read cannot reverse completion", async t => {
  const { page, healthy } = await fixturePage(t);
  healthy.active_tasks = { "delayed-sync": { status: "running", type: "sync" } };
  await page.route("**/api/status", route => route.fulfill({ json: healthy }));
  let pending;
  const first = new Promise(resolve => { pending = resolve; });
  let reads = 0;
  await page.route("**/api/task/delayed-sync", route => {
    if (!reads++) return pending(route);
    return route.fulfill({ json: { status: "completed", total_docs: 2, processed: 2, errors: 0 } });
  });
  await page.goto(base);
  const old = await first;
  await page.clock.runFor(2100);
  const completed = page.getByRole("heading", { name: "Sync Completed" });
  await completed.waitFor();
  await old.fulfill({ json: { status: "running", total_docs: 2, processed: 1, errors: 0 } });
  await page.clock.runFor(500);
  await completed.waitFor();
  assert.equal(await page.getByRole("button", { name: "Cancel", exact: true }).count(), 0);
});
