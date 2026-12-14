/** Document inspection contracts against the synthetic fixture only. */
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { mkdir } from "node:fs/promises";
import path from "node:path";
import { chromium } from "playwright";

const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ["127.0.0.1", "localhost"].includes(new URL(base).hostname));
let browser;
before(async () => { browser = await chromium.launch({ headless: true }); });
after(async () => { await browser?.close(); });

for (const theme of ["dark", "light"]) for (const width of [1440, 390]) {
  test(`document detail ${theme} ${width}`, async t => {
    const context = await browser.newContext({ viewport: { width, height: width === 390 ? 844 : 900 }, colorScheme: theme });
    t.after(() => context.close());
    await context.addInitScript(theme => localStorage.setItem("theme", theme), theme);
    const page = await context.newPage();
    assert.equal((await (await context.request.get(`${base}/api/_fixture`)).json()).fixture, "paperless-accuracy-ui-v1");
    assert.ok((await context.request.post(`${base}/api/_fixture/reset`)).ok());
    await page.goto(`${base}/documents/101`);
    await page.getByRole("heading", { name: "January premium statement", exact: true }).waitFor();
    const headings = await page.locator("main h2").allTextContents();
    assert.equal(headings[0], "Extracted from this document");
    assert.equal(headings[1], "Indexed chunks");
    const extracted = page.getByRole("region", { name: "Extracted from this document" });
    assert.equal(await extracted.getByRole("link", { name: "Alex Example", exact: true }).getAttribute("href"), "/graph?focus=person-1");
    assert.equal(await extracted.getByRole("link", { name: "Example Utility", exact: true }).getAttribute("href"), "/graph?focus=org-1");
    assert.match(await extracted.innerText(), /Issued by Example Utility/);
    for (const state of ["Supported", "Inferred", "Stated in 1, inferred in 1", "No support record"]) await extracted.getByText(state, { exact: true }).waitFor();
    const heading = await page.locator("h1").evaluate(element => ({ size: getComputedStyle(element).fontSize, height: getComputedStyle(element).lineHeight, family: getComputedStyle(element).fontFamily }));
    assert.equal(heading.size, "22px");
    assert.equal(heading.height, "28px");
    assert.match(heading.family, /Source Serif 4/);
    assert.equal(await page.locator("main a button, main button a").count(), 0);
    const toggle = page.getByRole("button", { name: "Original OCR text" });
    assert.equal(await toggle.getAttribute("aria-expanded"), "false");
    assert.equal(await page.getByRole("region", { name: "Original OCR text" }).count(), 0);
    if (process.env.UI_TEST_ARTIFACTS) {
      await mkdir(process.env.UI_TEST_ARTIFACTS, { recursive: true });
      await page.evaluate(() => document.fonts.ready);
      await page.screenshot({ path: path.join(process.env.UI_TEST_ARTIFACTS, `${width}-${theme}.png`) });
    }
    await toggle.click();
    const ocr = page.getByRole("region", { name: "Original OCR text" });
    assert.equal(await ocr.getAttribute("tabindex"), "0");
    await ocr.focus();
    assert.equal(await ocr.evaluate(element => element === document.activeElement), true);
    assert.match(await ocr.innerText(), /January statement: the premium is \$25/);
    assert.equal(await page.locator("main").evaluate(el => el.scrollWidth > el.clientWidth), false);
    await page.getByRole("textbox", { name: "Extraction review report" }).fill("Check the original premium.");
    await page.getByRole("button", { name: "Mark extraction wrong", exact: true }).click();
    const resolution = page.getByRole("combobox", { name: "Resolution", exact: true });
    await resolution.click();
    assert.equal(await page.locator("main").evaluate(element => Boolean(element.closest("[inert]"))), true);
    await page.keyboard.press("Tab");
    assert.equal(await page.getByRole("listbox").evaluate(element => element.contains(document.activeElement)), true);
    await page.keyboard.press("Escape");
    await page.waitForFunction(() => !document.querySelector("main").closest("[inert]"));
    // Radix restores focus after unmount, after the background stops being inert.
    await page.waitForFunction(element => element === document.activeElement, await resolution.elementHandle());
    assert.ok(await resolution.evaluate(element => element === document.activeElement));
    await resolution.click();
    await page.getByRole("option", { name: "Checked original extraction; no correction needed" }).click();
    await page.getByRole("textbox", { name: "Review note for report 1" }).fill("The original premium matches the extracted value.");
    await page.getByRole("button", { name: "Resolve reviewed report", exact: true }).click();
    await page.getByText("Dismissed after review:", { exact: false }).waitFor();
    await page.goto(`${base}/documents/102`);
    await page.getByText("Correspondent ID: 7", { exact: true }).waitFor();
    await page.goto(`${base}/documents/999999`);
    await page.getByRole("heading", { name: "Document not found", exact: true }).waitFor();
    assert.equal(await page.locator("main").getByRole("link", { name: "Back to Documents", exact: true }).getAttribute("href"), "/documents");
  });
}

test("document retry clears the failure while the new request is pending", async t => {
  const context = await browser.newContext();
  t.after(() => context.close());
  const page = await context.newPage();
  await page.route("**/api/document/101/detail", route => route.fulfill({ status: 503, json: { detail: "Synthetic detail failure" } }));
  await page.goto(`${base}/documents/101`);
  await page.getByText("API error: 503 Synthetic detail failure", { exact: true }).waitFor();
  await page.unroute("**/api/document/101/detail");
  let release;
  const request = new Promise(resolve => { release = resolve; });
  await page.route("**/api/document/101/detail", route => release(route));
  await page.getByRole("button", { name: "Retry loading document", exact: true }).click();
  const held = await request;
  await page.getByLabel("Loading document", { exact: true }).waitFor();
  assert.equal(await page.locator("main").getByRole("alert").count(), 0);
  await held.continue();
  await page.getByRole("heading", { name: "January premium statement", exact: true }).waitFor();
});

test("a nonnumeric document ID shows not found without a render loop", async t => {
  const context = await browser.newContext();
  t.after(() => context.close());
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(`${base}/documents/not-a-number`);
  await page.getByRole("heading", { name: "Document not found", exact: true }).waitFor();
  assert.deepEqual(errors, []);
});

test("an extracted entity without a name is listed by its type and a short identifier, not its UUID", async t => {
  const context = await browser.newContext();
  t.after(() => context.close());
  assert.ok((await context.request.post(`${base}/api/_fixture/reset`)).ok());
  const page = await context.newPage();
  page.setDefaultTimeout(5000);
  await page.route("**/api/document/101/detail", async route => {
    const response = await route.fetch();
    const body = await response.json();
    body.graph.entities.push({ labels: ["Organization"], props: { uuid: "5d0e8a44-0000-4000-8000-000000000003" } });
    await route.fulfill({ response, json: body });
  });
  await page.goto(`${base}/documents/101`);
  const extracted = page.getByRole("region", { name: "Extracted from this document" });
  await extracted.getByRole("link", { name: "Organization 5d0e8a", exact: true }).waitFor();
  assert.equal(await page.getByText("5d0e8a44-0000-4000-8000-000000000003").count(), 0);
});

test("document details show whole dates and distinguish incoming links and per-document support", async t => {
  const page = await browser.newPage();
  t.after(() => page.close());
  page.setDefaultTimeout(4000);
  await page.route("**/api/document/101/detail", async route => {
    const response = await route.fetch();
    const body = await response.json();
    body.paperless.created = "September 21, 2026";
    body.graph.relationships = [
      { direction: "in", rel_type: "ISSUED", props: { name: "Example Utility" },
        rel_props: { inferred: true, support_records: [{ source_doc: 101, inferred: false }] } },
      { direction: "out", rel_type: "MENTIONS", props: { name: "Alex Example" },
        rel_props: { source_doc_ids: [101, 102], support_records: [{ source_doc: 102, inferred: true }] } },
    ];
    await route.fulfill({ response, json: body });
  });
  await page.goto(`${base}/documents/101`);
  await page.getByText("Date: 21 Sep 2026", { exact: true }).waitFor();
  const extracted = page.getByRole("region", { name: "Extracted from this document" });
  const incoming = extracted.getByRole("listitem").filter({ hasText: "Example Utility" }).filter({ hasText: /issued/i });
  assert.match(await incoming.innerText(), /Example Utility issued this document/);
  await incoming.getByText("Supported", { exact: true }).waitFor();
  await extracted.getByText("Stated in 1, inferred in 1", { exact: true }).waitFor();
});

test("a successful reindex with a failed refresh warns about the stale document", async t => {
  const page = await browser.newPage();
  t.after(() => page.close());
  page.setDefaultTimeout(4000);
  await page.goto(`${base}/documents/101`);
  const reindex = page.getByRole("button", { name: "Reindex", exact: true });
  await reindex.waitFor();
  await page.route("**/api/reindex/101", route => route.fulfill({ json: { status: "completed" } }));
  await page.route("**/api/document/101/detail", route => route.fulfill({ status: 503, json: { detail: "Unavailable" } }));
  await reindex.click();
  const warning = page.getByRole("alert").filter({ hasText: "503" });
  await warning.waitFor();
  assert.match(await warning.innerText(), /out of date/i);
  assert.equal(await page.getByText(/Inspect the extracted facts/).count(), 0);
  await page.unroute("**/api/document/101/detail");
  await warning.getByRole("button", { name: "Reload document" }).click();
  await warning.waitFor({ state: "hidden" });
});
