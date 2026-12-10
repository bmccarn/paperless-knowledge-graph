/** Record nodes (a policy, a lab result) have no name: their display_name shows in typeahead, Focus, the inspector and the table. */
import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { chromium } from "playwright";

const base = process.env.UI_TEST_BASE_URL;
assert.ok(["localhost", "127.0.0.1"].includes(new URL(base).hostname));
const POLICY = "Policy KT-7710 · Auto";
const LAB = "LDL cholesterol 131 mg/dL";
let browser;
before(async () => { browser = await chromium.launch(); });
after(async () => { await browser.close(); });

async function newPage(t) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  const page = await context.newPage();
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.request.post(`${base}/api/_fixture/reset`);
  return page;
}

test("the fixture serves records as the backend stores them: a display name and no name", async t => {
  const page = await newPage(t);
  const { results } = await (await page.request.get(`${base}/api/graph/search?q=kt-7710`)).json();
  assert.equal(results.length, 1);
  assert.equal(results[0].properties.display_name, POLICY);
  assert.equal("name" in results[0].properties, false);
});

test("typeahead finds a policy by its number and a lab result by its test name", async t => {
  const page = await newPage(t);
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: "Search Ctrl K, pages and archive", exact: true }).click();
  const input = page.getByRole("combobox", { name: "Search pages and archive", exact: true });
  for (const [query, name] of [["KT-7710", POLICY], ["ldl chol", LAB]]) {
    await input.fill(query);
    await page.getByRole("option", { name, exact: true }).waitFor();
    assert.equal(await page.getByRole("option", { name: /^Insurance policy [0-9a-f]{6}$/i }).count(), 0);
  }
  await page.getByRole("option", { name: LAB, exact: true }).click();
  await page.waitForURL(/focus=rec-lab/);
});

test("Focus, the inspector and the table name a record by its display name", async t => {
  const page = await newPage(t);
  await page.goto(`${base}/graph?focus=rec-policy`);
  await page.getByRole("heading", { name: POLICY, exact: true }).first().waitFor();
  assert.ok(await page.getByText(LAB, { exact: true }).count() > 0, "the linked record is named");
  assert.equal(await page.getByText(/Insurance policy [0-9a-f]{6}|Medical result [0-9a-f]{6}/i).count(), 0);
  await page.goto(`${base}/graph?focus=rec-policy&view=table`);
  const table = page.getByRole("table", { name: `Links of ${POLICY}` });
  await table.getByRole("cell", { name: LAB, exact: true }).waitFor();
});
