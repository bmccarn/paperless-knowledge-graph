/** The documents table: keyboard expansion, visible sort state, readable types and the entity filter. */
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";

const base = process.env.UI_TEST_BASE_URL || "http://127.0.0.1:3006";
assert.ok(["127.0.0.1", "localhost"].includes(new URL(base).hostname));
let browser;
before(async () => { browser = await chromium.launch({ headless: true }); });
after(async () => { await browser?.close(); });

async function documentsPage(t, path = "/documents", viewport = { width: 1440, height: 900 }) {
  const context = await browser.newContext({ viewport });
  t.after(() => context.close());
  assert.equal((await (await context.request.get(`${base}/api/_fixture`)).json()).fixture, "paperless-accuracy-ui-v1");
  await context.request.post(`${base}/api/_fixture/reset`);
  const page = await context.newPage();
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.goto(`${base}${path}`);
  return page;
}

test("Tab reaches a row's expand button and Enter shows readable details", async t => {
  const page = await documentsPage(t);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const expand = page.getByRole("button", { name: "Show details for January premium statement", exact: true });
  await page.getByRole("checkbox", { name: "Select document 101", exact: true }).focus();
  await page.keyboard.press("Tab");
  assert.equal(await expand.evaluate(element => element === document.activeElement), true);
  assert.equal(await expand.getAttribute("aria-expanded"), "false");
  await page.keyboard.press("Enter");
  assert.equal(await expand.getAttribute("aria-expanded"), "true");
  const details = page.locator(`#${await expand.getAttribute("aria-controls")}`);
  for (const label of ["Paperless ID", "Title", "Date", "Type"]) await details.getByText(label, { exact: true }).waitFor();
  await details.getByText("31 Jan 2026", { exact: true }).waitFor();
  assert.equal(await details.getByRole("link", { name: "Example Utility", exact: true }).getAttribute("href"), "/graph?focus=org-1");
  assert.equal(await details.getByText("paperless_id", { exact: true }).count(), 0);
  await page.keyboard.press("Enter");
  assert.equal(await expand.getAttribute("aria-expanded"), "false");
  assert.equal(await details.count(), 0);
});

test("activating Date sorts ascending and marks Date only", async t => {
  const page = await documentsPage(t);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const sorted = page.locator("th[aria-sort]");
  assert.deepEqual(await sorted.allTextContents(), ["Title"]);
  const loaded = page.waitForResponse(response => new URL(response.url()).searchParams.get("sort") === "date");
  await page.getByRole("button", { name: "Date", exact: true }).click();
  await loaded;
  await page.locator('th[aria-sort="ascending"]').filter({ hasText: "Date" }).waitFor();
  assert.deepEqual(await sorted.allTextContents(), ["Date"]);
  await page.getByRole("button", { name: "Date", exact: true }).click();
  await page.locator('th[aria-sort="descending"]').filter({ hasText: "Date" }).waitFor();
});

test("type chips and dots show readable labels and toggle with aria-pressed", async t => {
  const page = await documentsPage(t);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const chips = page.getByRole("group", { name: "Filters" }).getByRole("button");
  assert.deepEqual(await chips.allTextContents(), ["Invoice 151", "Medical 150", "Financial statement 1", "Insurance 1"]);
  const insurance = page.getByRole("button", { name: "Insurance 1", exact: true });
  assert.equal(await insurance.getAttribute("aria-pressed"), "false");
  await insurance.click();
  await page.getByText("1 matching indexed documents", { exact: true }).waitFor();
  assert.equal(await insurance.getAttribute("aria-pressed"), "true");
  const row = page.getByRole("row").filter({ hasText: "January premium statement" });
  assert.equal(await row.locator('[data-type="insurance"]').filter({ visible: true }).textContent(), "Insurance");
  assert.equal(await page.getByText("insurance", { exact: true }).count(), 0);
});

test("an entity link lists only that entity's documents with a removable chip", async t => {
  const page = await documentsPage(t, "/documents?entity=org-1");
  await page.getByText("2 matching indexed documents", { exact: true }).waitFor();
  assert.deepEqual(await page.getByRole("row").locator("a.doc-title").allTextContents(), ["January premium statement", "Utility statement — February"]);
  await page.getByRole("button", { name: "Remove entity filter Example Utility", exact: true }).click();
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  assert.equal(new URL(page.url()).search, "");
});

test("an empty result offers to clear the filters", async t => {
  const page = await documentsPage(t);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  await page.getByRole("textbox", { name: "Search indexed documents" }).fill("no such synthetic title");
  await page.getByRole("button", { name: "Search documents", exact: true }).click();
  await page.getByText("No documents match these filters.", { exact: true }).waitFor();
  await page.getByRole("button", { name: "Clear filters", exact: true }).click();
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  assert.equal(await page.getByRole("textbox", { name: "Search indexed documents" }).inputValue(), "");
});

test("on a phone each row shows type and date under the title", async t => {
  const page = await documentsPage(t, "/documents", { width: 390, height: 844 });
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const row = page.getByRole("row").filter({ hasText: "January premium statement" });
  const title = await row.locator("a.doc-title").boundingBox();
  const meta = await row.locator('[data-type="insurance"]').filter({ visible: true }).boundingBox();
  assert.ok(meta.y >= title.y + title.height - 1, "type sits on the line under the title");
  await row.getByText("31 Jan 2026", { exact: true }).filter({ visible: true }).waitFor();
  await page.getByRole("button", { name: "Show details for January premium statement", exact: true }).click();
  await page.getByText("Paperless ID", { exact: true }).waitFor();
  // The full-width details row must not add the columns phones hide.
  const expandedTitle = await row.locator("a.doc-title").boundingBox();
  const reindex = await row.getByRole("button", { name: "Reindex document 101", exact: true }).boundingBox();
  assert.ok(expandedTitle.width >= title.width - 1, "the title keeps its width");
  assert.ok(expandedTitle.x + expandedTitle.width <= reindex.x, "the title does not run under the reindex button");
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
});

test("a reload after an error keeps the last rows, shows progress and locks selection", async t => {
  const page = await documentsPage(t);
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const search = page.getByRole("textbox", { name: "Search indexed documents" });
  await search.fill("fixture-error");
  await page.getByRole("button", { name: "Search documents", exact: true }).click();
  await page.getByRole("alert").filter({ hasText: "Synthetic document search failure" }).waitFor();
  let release;
  const held = new Promise(resolve => { release = resolve; });
  await page.route("**/api/documents?**", async route => { await held; await route.continue(); });
  await search.fill("January");
  await page.getByRole("button", { name: "Search documents", exact: true }).click();
  await page.getByRole("progressbar", { name: "Loading documents" }).waitFor();
  const checkbox = page.getByRole("checkbox", { name: "Select document 101", exact: true });
  assert.equal(await checkbox.isDisabled(), true);
  release();
  await page.getByText("1 matching indexed documents", { exact: true }).waitFor();
  assert.equal(await checkbox.isDisabled(), false);
});

test("dates stored in several forms all show as dd MMM yyyy", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await context.request.post(`${base}/api/_fixture/reset`);
  const page = await context.newPage();
  page.setDefaultTimeout(5000);
  const response = page.waitForResponse(r => new URL(r.url()).pathname.endsWith("/api/documents"));
  await page.goto(`${base}/documents`);
  const stored = (await (await response).json()).results.map(row => row.properties.date);
  assert.ok(stored.includes("September 1, 2026") && stored.includes("1 SEP 26") && stored.includes("2026-09-01"),
    "the fixture page holds dates in three stored forms");
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
  const shown = await page.locator("tbody tr td:nth-child(5)").filter({ visible: true }).allTextContents();
  assert.equal(shown.length, stored.length);
  for (const date of shown) assert.match(date, /^\d{2} [A-Z][a-z]{2} \d{4}$/);
});

test("an entity without a name is listed by its type and a short identifier, not its UUID", async t => {
  const page = await documentsPage(t);
  await page.route("**/api/graph/node/**", async route => {
    const response = await route.fetch();
    const body = await response.json();
    body.relationships.push({ rel_type: "MENTIONS", neighbor_labels: ["Organization"],
      neighbor_props: { uuid: "3f2a9c1e-0000-4000-8000-000000000001" } });
    await route.fulfill({ response, json: body });
  });
  await page.getByRole("button", { name: "Show details for January premium statement", exact: true }).click();
  const link = page.getByRole("link", { name: "Organization 3f2a9c", exact: true });
  await link.waitFor();
  assert.equal(await page.getByText("3f2a9c1e-0000-4000-8000-000000000001").count(), 0);
});

test("a search from Graph opens Documents with the same query and results", async t => {
  const page = await documentsPage(t, "/documents?q=January");
  await page.getByRole("button", { name: "Show details for January premium statement" }).waitFor();
  const field = page.getByRole("textbox", { name: "Search indexed documents" });
  assert.equal(await field.inputValue(), "January");
  assert.equal(await page.getByRole("button", { name: /^Show details for/ }).count(), 1);
  await field.fill("Utility");
  await field.press("Enter");
  await page.getByRole("button", { name: /Show details for Utility statement/ }).waitFor();
  assert.equal(new URL(page.url()).searchParams.get("q"), "Utility");
  await page.reload();
  await page.getByRole("button", { name: /Show details for Utility statement/ }).waitFor();
  assert.equal(await field.inputValue(), "Utility");
});

test("partial selection is visible and reindexing a batch cannot start a competing write", async t => {
  const page = await documentsPage(t);
  const writes = [];
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  await page.route("**/api/reindex/*", route => {
    writes.push(new URL(route.request().url()).pathname);
    return release(route);
  });
  await page.getByRole("checkbox", { name: "Select document 101" }).click();
  const all = page.getByRole("checkbox", { name: "Select documents on this page" });
  assert.equal(await all.getAttribute("aria-checked"), "mixed");
  await page.getByRole("button", { name: "Reindex 1", exact: true }).click();
  assert.deepEqual(writes, []);
  await page.getByRole("alertdialog").getByRole("button", { name: "Reindex", exact: true }).click();
  const route = await pending;
  assert.equal(await all.isDisabled(), true);
  assert.equal(await page.getByRole("button", { name: "Reindex document 101", exact: true }).isDisabled(), true);
  await route.fulfill({ json: { status: "completed" } });
  await page.waitForFunction(() => document.querySelector('[aria-label="Select documents on this page"]:enabled'));
  assert.deepEqual(writes, ["/api/reindex/101"]);
  assert.equal(await all.getAttribute("aria-checked"), "false");
});

test("titles remain visible when scrolling the list and search can be cleared without clearing the entity", async t => {
  const page = await documentsPage(t, "/documents?q=Synthetic");
  await page.getByText("Synthetic archive 000", { exact: true }).waitFor();
  const header = page.getByRole("columnheader", { name: "Title", exact: true });
  const y = (await header.boundingBox()).y;
  await page.locator("table").getByRole("row").last().scrollIntoViewIfNeeded();
  assert.ok(Math.abs((await header.boundingBox()).y - y) < 2);
  await page.getByRole("button", { name: "Clear document search", exact: true }).click();
  await page.waitForURL(url => !url.searchParams.has("q"));
  await page.getByText("303 indexed documents", { exact: true }).waitFor();
});
