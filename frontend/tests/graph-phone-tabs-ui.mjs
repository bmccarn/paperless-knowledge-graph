/** The phone list-first entity page at 390 x 844: facts, Links, Evidence and Graph tabs with tab= in the URL. */
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import path from "node:path";
import { chromium } from "playwright";

const base = process.env.UI_TEST_BASE_URL;
assert.ok(base && ["127.0.0.1", "localhost"].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || ".browser-artifacts/graph-phone-tabs-ui");
await mkdir(artifacts, { recursive: true });
const browser = await chromium.launch();
const errors = [];
const eventually = async check => { for (let i = 0; i < 50 && !check(); i++) await new Promise(resolve => setTimeout(resolve, 100)); assert.ok(check(), "Retry sent another request"); };
const tab = (page, name) => page.getByRole("tab", { name: new RegExp(`^${name}`) });
const open = async (url, viewport = { width: 390, height: 844 }, theme = "light") => {
  const context = await browser.newContext({ viewport });
  await context.addInitScript(theme => localStorage.setItem("theme", theme), theme);
  const page = await context.newPage();
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(`${base}${url}`);
  return page;
};
try {
  // A focus link opens Links: the entity's facts and "Ask about this" above three tabs, no canvas.
  const page = await open("/graph?focus=nb-rowan");
  const tabs = page.getByRole("tablist");
  await tabs.waitFor();
  assert.deepEqual(await tabs.getByRole("tab").evaluateAll(items => items.map(item => item.textContent.replace(/\d+$/, "").trim())), ["Links", "Evidence", "Graph"]);
  assert.equal(await tab(page, "Links").getAttribute("aria-selected"), "true");
  assert.equal(await page.getByRole("heading", { name: "Rowan Vale", level: 2 }).count(), 1);
  const ask = page.getByRole("link", { name: "Ask about this", exact: true });
  assert.ok(await ask.isVisible());
  const askBox = await ask.boundingBox(), tabsBox = await tabs.boundingBox();
  assert.ok(askBox.y + askBox.height <= tabsBox.y, "Ask about this sits above the tabs");
  assert.equal(await page.locator("canvas").count(), 0, "Links draws no canvas");
  const panel = page.getByRole("tabpanel");
  assert.ok(await panel.getByRole("heading", { level: 3 }).count() >= 2, "Links are grouped by family");
  const row = panel.getByRole("button", { name: /Juniper Okafor/ }).first();
  await row.waitFor();
  assert.equal(Math.round((await row.boundingBox()).height), 48, "A link row is 48 px tall");
  assert.equal(await page.getByRole("button", { name: /^View/ }).count() + await page.getByRole("button", { name: "Legend", exact: true }).count(), 0, "No view button or legend outside the Graph tab");
  await page.screenshot({ path: path.join(artifacts, "phone-links.png") });

  // A row opens that link's evidence; the name of its entity opens that entity's own page.
  await row.click();
  await page.getByRole("complementary", { name: "Evidence inspector" }).getByRole("heading", { name: /Juniper Okafor/ }).waitFor();
  await page.getByRole("button", { name: "Clear selection" }).click();

  // A reload restores the selected link, even when it is past the first rows of its family, and its evidence sheet.
  const key = "nb-rowan~COVERS~nb-coverage-1";
  await page.goto(`${base}/graph?${new URLSearchParams({ focus: "nb-rowan", tab: "links", sel: key })}`);
  await page.getByRole("complementary", { name: "Evidence inspector" }).waitFor();
  assert.equal(await page.locator("button[aria-current]").count(), 1, "The selected link keeps its row");
  await page.getByRole("button", { name: "Clear selection" }).click();
  await page.waitForURL(url => !url.searchParams.has("sel"));

  // Switching tabs changes tab=, and a reload restores it.
  await tab(page, "Evidence").click();
  await page.waitForURL(url => url.searchParams.get("tab") === "evidence");
  assert.ok(await panel.getByRole("link", { name: /\d{4}|20\d\d/ }).count() > 0 || await panel.getByRole("list").count() > 0, "Evidence lists documents");
  await page.reload();
  await tabs.waitFor();
  assert.equal(await tab(page, "Evidence").getAttribute("aria-selected"), "true");
  await tab(page, "Links").click();
  await page.waitForURL(url => url.searchParams.get("tab") === "links");

  // The Graph tab holds the view selector, the canvas and the legend inside Filters.
  await tab(page, "Graph").click();
  await page.waitForURL(url => url.searchParams.get("tab") === "graph");
  await page.locator("canvas").first().waitFor({ state: "visible" });
  const views = page.getByRole("button", { name: /^View:/ });
  assert.equal(await views.count(), 1, "One view selector, in the Graph tab");
  assert.equal(await page.getByRole("button", { name: "Legend", exact: true }).count(), 0, "The canvas has no Legend button on phone");
  await page.getByRole("button", { name: /^Filters/ }).first().click();
  const filters = page.getByRole("dialog", { name: "Filters" });
  await filters.getByRole("heading", { name: "Legend", exact: true }).waitFor();
  assert.ok(await filters.getByRole("list", { name: "Kinds" }).count() > 0, "Filters contains the legend");
  await page.keyboard.press("Escape");
  await page.reload();
  await page.locator("canvas").first().waitFor({ state: "visible" });
  assert.equal(await tab(page, "Graph").getAttribute("aria-selected"), "true");

  // Table opens Links; Explore stays in the Graph tab; Paths leaves the tabs.
  await page.getByRole("button", { name: /^View:/ }).click();
  await page.getByRole("button", { name: /^Table/ }).click();
  await page.waitForURL(url => url.searchParams.get("tab") === "links" && !url.searchParams.has("view"));
  assert.equal(await tab(page, "Links").getAttribute("aria-selected"), "true");
  await page.goto(`${base}/graph?focus=nb-rowan&view=table`);
  await tabs.waitFor();
  assert.equal(await tab(page, "Links").getAttribute("aria-selected"), "true", "A table link opens Links");
  await tab(page, "Graph").click();
  await page.getByRole("button", { name: /^View:/ }).click();
  await page.getByRole("button", { name: /^Explore/ }).click();
  await page.waitForURL(url => url.searchParams.get("view") === "explore" && url.searchParams.get("tab") === "graph");
  await page.getByRole("button", { name: /^View:/ }).click();
  await page.getByRole("button", { name: /^Paths/ }).click();
  await page.waitForURL(url => url.searchParams.get("view") === "path");
  assert.equal(await page.getByRole("tablist").count(), 0, "Paths has no tabs");

  // Phone Paths keeps its stepper and draws no canvas.
  await page.goto(`${base}/graph?focus=nb-money-0&view=path&a=nb-money-0&b=nb-places-1`);
  await page.getByRole("list", { name: "Steps of the path" }).waitFor();
  assert.equal(await page.locator("canvas").count(), 0);
  assert.equal(await page.getByRole("tablist").count(), 0);

  // Explicit archive links and the desktop page are unchanged.
  await page.goto(`${base}/graph?view=overview`);
  await page.getByRole("heading", { name: "Graph", level: 1 }).waitFor();
  assert.equal(await page.getByRole("tablist").count(), 0, "The archive map has no entity tabs");
  const desktop = await open("/graph?focus=nb-rowan", { width: 1440, height: 900 });
  await desktop.locator("canvas").first().waitFor({ state: "visible" });
  assert.equal(await desktop.getByRole("tablist").count(), 0, "Desktop has no entity tabs");

  // Open in table from an expanded inspector leaves the Links list its full height, and view keys set tab= like the View sheet.
  const expanded = await open("/graph?focus=nb-rowan&tab=graph&sel=nb-rowan");
  await expanded.getByRole("button", { name: "Expand inspector", exact: true }).click();
  await expanded.getByRole("button", { name: "Collapse inspector", exact: true }).waitFor();
  await expanded.getByRole("button", { name: "Open in table", exact: true }).click();
  await expanded.waitForURL(url => url.searchParams.get("tab") === "links" && !url.searchParams.has("sel"));
  await tab(expanded, "Links").waitFor();
  assert.ok((await expanded.getByRole("tabpanel").boundingBox()).height > 300, "Links is not squeezed to the expanded sheet's canvas height");
  assert.equal(await expanded.getByRole("complementary", { name: "Evidence inspector" }).count(), 0);
  await tab(expanded, "Graph").click();
  await expanded.locator("canvas").first().waitFor({ state: "visible" });
  await expanded.keyboard.press("t");
  await expanded.waitForURL(url => url.searchParams.get("tab") === "links");
  assert.equal(await tab(expanded, "Links").getAttribute("aria-selected"), "true");
  assert.equal(new URL(expanded.url()).searchParams.has("view"), false, "Table is the Links tab, not a view, on phone");

  // The Graph tab keeps the cross-link error and its Retry visible.
  const failing = await open("/graph?focus=nb-rowan&tab=graph");
  let requests = 0;
  await failing.context().route("**/api/graph/subgraph?**", route => { requests += 1; return route.fulfill({ status: 503, json: { detail: "Synthetic outage" } }); });
  await failing.reload();
  const retry = failing.getByRole("button", { name: "Retry", exact: true });
  await retry.waitFor({ state: "visible" });
  const before = requests;
  await retry.click();
  await eventually(() => requests > before);

  // Both themes, for the phase screenshot review.
  for (const theme of ["light", "dark"]) {
    for (const name of ["links", "evidence", "graph"]) {
      const shot = await open(`/graph?focus=nb-rowan&tab=${name}`, undefined, theme);
      await shot.getByRole("tablist").waitFor();
      if (name === "graph") await shot.locator("canvas").first().waitFor({ state: "visible" });
      await shot.waitForTimeout(600);
      await shot.screenshot({ path: path.join(artifacts, `phone-${name}-${theme}.png`) });
      await shot.context().close();
    }
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}
