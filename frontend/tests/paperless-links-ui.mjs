/** External Paperless links: offered only when their destination is known, never as a route of this app. */
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";

const base = process.env.UI_TEST_BASE_URL || "http://127.0.0.1:3006";
assert.ok(["127.0.0.1", "localhost"].includes(new URL(base).hostname));
let browser;
before(async () => { browser = await chromium.launch({ headless: true }); });
after(async () => { await browser?.close(); });

async function open(t, path, config) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  assert.equal((await (await context.request.get(`${base}/api/_fixture`)).json()).fixture, "paperless-accuracy-ui-v1");
  await context.request.post(`${base}/api/_fixture/reset`);
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  if (config) await page.route("**/api/config", config);
  const answered = config && page.waitForResponse(response => new URL(response.url()).pathname === "/api/config");
  await page.goto(`${base}${path}`);
  // Once the configuration has answered and React has rendered with it, an absent link is the real outcome.
  page.settled = async () => { await answered; await page.waitForLoadState("networkidle"); await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))); };
  return page;
}
/** Every anchor that names Paperless, with where it goes. */
const paperlessLinks = page => page.evaluate(() => [...document.querySelectorAll("a")]
  .filter(a => /paperless/i.test(`${a.textContent} ${a.getAttribute("aria-label") ?? ""}`) && !/^Paperless ID$/.test(a.textContent.trim()))
  .map(a => a.getAttribute("href")));

const failing = route => route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ detail: "Synthetic config failure" }) });
const empty = route => route.fulfill({ json: { paperless_url: "" } });

const PAGES = [
  ["/documents/101", page => page.getByRole("heading", { name: "January premium statement" }).waitFor(), "document page"],
  ["/hubs", page => page.getByText("303 matching indexed documents", { exact: false }).first().waitFor(), "hubs"],
];

for (const [name, config] of [["fails", failing], ["is empty", empty]]) {
  for (const [path, ready, label] of PAGES) {
    test(`the ${label} offers no Paperless link while the configuration ${name}`, async t => {
      const page = await open(t, path, config);
      await ready(page);
      await page.settled();
      assert.deepEqual(await paperlessLinks(page), []);
    });
  }
  test(`the documents table offers no Paperless link while the configuration ${name}`, async t => {
    const page = await open(t, "/documents", config);
    await page.getByText("303 indexed documents", { exact: true }).waitFor();
    await page.getByRole("button", { name: "Show details for January premium statement", exact: true }).click();
    await page.getByText("Paperless ID", { exact: true }).waitFor();
    await page.settled();
    assert.deepEqual(await paperlessLinks(page), []);
    // The ID stays readable and the in-app link still works.
    await page.getByRole("link", { name: "January premium statement", exact: true }).first().click();
    await page.waitForURL("**/documents/101");
  });
}

test("a delayed configuration hides the link until it resolves, then links to the configured Paperless", async t => {
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const page = await open(t, "/documents/101", async route => { await gate; await route.continue(); });
  await page.getByRole("heading", { name: "January premium statement" }).waitFor();
  assert.deepEqual(await paperlessLinks(page), []);
  release();
  const link = page.getByRole("link", { name: "Open in Paperless", exact: true });
  await link.waitFor();
  assert.equal(await link.getAttribute("href"), "http://127.0.0.1:8000/documents/101/");
});

test("a source offers no Paperless link while the configuration fails, and its in-app link still works", async t => {
  const page = await open(t, "/query", failing);
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("What does the policy say? margin-claims");
  await input.press("Enter");
  const sources = page.getByRole("article", { name: "Answer" }).last().getByRole("region", { name: "Sources" });
  await sources.waitFor();
  assert.deepEqual(await sources.getByRole("link", { name: /^Open in Paperless/ }).evaluateAll(links => links.map(a => a.getAttribute("href"))), []);
  assert.equal(await sources.getByRole("link", { name: /^Open\b(?! in Paperless)/ }).first().getAttribute("href"), "/documents/101");
});
