/** Reviewed names and merges against synthetic local records. */
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import path from "node:path";
import { createRequire } from "node:module";
import { chromium } from "playwright";
import { test } from "node:test";

const base = process.env.UI_TEST_BASE_URL;
const require = createRequire(import.meta.url);
assert.ok(["127.0.0.1", "localhost"].includes(new URL(base).hostname));
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS);
const names = { "nb-rowan": "Rowan Vale", "nb-rowan-dup-1": "Rowan M. Vale", "nb-rowan-dup-2": "Rowan Cedar" };
const byButton = (locator, name) => locator.getByRole("button", { name, exact: true });

async function mockReview(page, requests) {
  let aliases = [];
  let history = [];
  await page.route("**/api/entity-review/**", async route => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname.split("/").at(-1);
    const input = request.method() === "POST" ? request.postDataJSON() : null;
    if (input) requests.push({ path, input });
    if (url.pathname.includes("/identity/")) return route.fulfill({ json: {
      uuid: path, name: names[path], label: "Person", version: "a".repeat(64), aliases, alias_history: history,
      matches: [
        { uuid: "nb-rowan-dup-1", name: names["nb-rowan-dup-1"], documents: 2, reason: "Matching middle initial", shared: [101] },
        { uuid: "nb-rowan-dup-2", name: names["nb-rowan-dup-2"], documents: 1, reason: "Same first name and shared document", shared: [102] },
      ],
    } });
    if (path === "preview") return route.fulfill({ json: {
      version: input.primary_uuid.padEnd(64, "a"), primary_uuid: input.primary_uuid, label: "Person",
      records: [input.primary_uuid, ...input.duplicate_uuids].map(uuid => ({
        uuid, name: names[uuid], documents: uuid === "nb-rowan-dup-2" ? [102] : [101, 102], aliases: [], reviewed: [],
        conflicts: uuid === input.primary_uuid ? [] : ["different_identity_hints"],
      })),
      documents: { 101: { title: "Change of address" }, 102: { title: null } },
      links: [{ type: "WORKS_AT", direction: "out", neighbor: "org-1", name: "Example Utility", members: [input.primary_uuid],
        documents: [101], support_state: "inferred", inferred_count: 1, stated_count: 0 }],
      risk_flags: ["shared_source_document", "different_identity_hints"],
    } });
    if (path === "alias") {
      if (input.action === "confirm") {
        aliases = [{ name: input.alias, forms: [], status: "confirmed" }];
        history = [{ review_id: "review1", alias: input.alias, action: "alias_confirmed", status: "active",
          created_at: "2026-06-01T12:00:00Z", can_undo: true }];
      } else if (input.action === "remove") {
        aliases = [];
        history.unshift({ ...history[0], review_id: "review2", action: "alias_removed" });
        history[1].can_undo = false;
      } else {
        aliases = [{ name: input.alias, forms: [], status: "confirmed" }];
        history[0].can_undo = false;
        history[0].status = "reverted";
      }
      return route.fulfill({ json: { status: "active" } });
    }
    if (path === "merge-group") return route.fulfill({ json: { merge_id: "test-group", primary_uuid: input.primary_uuid, merged_count: input.duplicate_uuids.length } });
    if (path === "unmerge") return route.fulfill({ json: { status: "reverted" } });
    return route.continue();
  });
}

async function inspect(page, dialog, stamp) {
  await page.evaluate(() => document.fonts.ready);
  const violations = await dialog.evaluate(async el => {
    const audit = await window.axe.run(el, {
      runOnly: { type: "tag", values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"] },
    });
    return audit.violations.map(({ id, nodes }) => [id, nodes.map(node => node.target)]);
  });
  assert.deepEqual(violations, [], stamp);
  await page.screenshot({ path: path.join(artifacts, stamp + ".png") });
  const fit = await dialog.evaluate(el => {
    const rect = el.getBoundingClientRect();
    return { width: el.scrollWidth - el.clientWidth, vertical: el.scrollHeight - el.clientHeight,
      inside: rect.left >= -1 && rect.right <= innerWidth + 1 && rect.top >= -1 && rect.bottom <= innerHeight + 1 };
  });
  assert.ok(fit.inside && fit.width < 2 && fit.vertical < 2, stamp + JSON.stringify(fit));
}

for (const [width, height, theme] of [[1440, 900, "light"], [390, 844, "dark"], [320, 568, "light"], [667, 375, "dark"]]) {
  test(`identity review at ${width} × ${height}, ${theme}`, async () => {
    await mkdir(artifacts, { recursive: true });
    const browser = await chromium.launch({ headless: true });
    try {
      const page = await browser.newPage({ viewport: { width, height }, colorScheme: theme, reducedMotion: "reduce" });
      page.setDefaultTimeout(6000);
      const errors = [], requests = [];
      page.on("pageerror", error => errors.push(error.message));
      assert.equal((await (await page.request.get(base + "/api/_fixture")).json()).fixture, "paperless-accuracy-ui-v1");
      await mockReview(page, requests);
      await page.addInitScript(() => localStorage.setItem("theme", "system"));
      await page.goto(base + "/graph?focus=nb-rowan");
      await page.addScriptTag({ path: require.resolve("axe-core/axe.min.js") });
      await page.locator("html." + theme).waitFor();
      const open = byButton(page, "Manage identity").first();
      await open.waitFor();
      await open.focus();
      await page.keyboard.press("Enter");
      const dialog = page.getByRole("dialog");
      const matches = dialog.getByRole("checkbox");
      await matches.first().waitFor();
      await inspect(page, dialog, `${width}-matches`);
      assert.ok(await matches.first().evaluate(el => el.getBoundingClientRect().bottom <=
        document.querySelector('[role="tabpanel"]').getBoundingClientRect().bottom), "first suggestion is visible");
      await matches.first().focus();
      const graphUrl = page.url();
      await page.keyboard.press("3");
      assert.equal(page.url(), graphUrl);
      await page.keyboard.press("Space");
      await matches.nth(1).check();
      await byButton(dialog, "Preview merge (3)").click();
      await dialog.getByText("Choose the primary record").waitFor();
      await dialog.getByRole("radio").first().focus();
      await page.keyboard.press("ArrowDown");
      await dialog.getByRole("radio", { name: /Rowan M. Vale/, checked: true }).waitFor();
      await dialog.getByRole("status").getByText("Rowan M. Vale", { exact: true }).waitFor();
      assert.equal(await dialog.getByRole("radio", { checked: true }).evaluate(el => document.activeElement === el), true);
      await inspect(page, dialog, `${width}-preview`);
      await dialog.getByText("Compare 2 affected records").click();
      const comparison = dialog.locator("details[open]").first();
      assert.equal(await comparison.getByRole("link").count(), 2);
      await dialog.getByText("Compare 2 affected records").click();
      await dialog.getByText("Documents (2)", { exact: true }).click();
      await dialog.getByRole("link", { name: /Change of address/ }).first().waitFor();
      await dialog.getByText("Relationships (1)", { exact: true }).click();
      await dialog.getByText(/Inferred ·/).waitFor();
      assert.equal(requests.filter(r => r.path === "merge-group").length, 0);
      await byButton(dialog, "Merge 3 records").click();
      await byButton(dialog, "Undo merge").waitFor();
      const merges = requests.filter(r => r.path === "merge-group");
      assert.equal(merges.length, 1);
      assert.equal(merges[0].input.primary_uuid, "nb-rowan-dup-1");
      assert.deepEqual(merges[0].input.duplicate_uuids, ["nb-rowan", "nb-rowan-dup-2"]);
      assert.equal(merges[0].input.version, "nb-rowan-dup-1".padEnd(64, "a"));
      await byButton(dialog, "Undo merge").click();
      await dialog.getByText("Merge undone", { exact: true }).waitFor();
      assert.equal(requests.at(-1).input.merge_id, "test-group");
      await byButton(dialog, "Done").click();
      await dialog.waitFor({ state: "hidden" });
      assert.equal(page.url(), graphUrl);
      await open.click();
      await dialog.getByRole("tab", { name: "Aliases" }).click();
      await dialog.getByLabel("Add an alternate name").fill("Rowan Pine");
      await byButton(dialog, "Add").click();
      assert.equal(requests.filter(r => r.path === "alias").length, 0);
      await byButton(dialog, "Confirm alias").click();
      await byButton(dialog, "Remove Rowan Pine").waitFor();
      await inspect(page, dialog, `${width}-aliases`);
      await byButton(dialog, "Remove Rowan Pine").click();
      await byButton(dialog, "Remove alias").click();
      await dialog.getByText(/Alias removed/).waitFor();
      await dialog.getByRole("tab", { name: "History" }).click();
      await byButton(dialog, "Undo").click();
      await byButton(dialog, "Undo change").click();
      await dialog.getByText("Alias change undone.").waitFor();
      assert.deepEqual(requests.filter(r => r.path === "alias").map(r => r.input.action), ["confirm", "remove", "undo"]);
      await page.keyboard.press("Escape");
      await dialog.waitFor({ state: "hidden" });
      await open.click();
      await matches.first().check();
      await byButton(dialog, "Preview merge (2)").click();
      await dialog.getByRole("radio", { name: /Rowan M. Vale/ }).check();
      await dialog.getByRole("status").getByText("Rowan M. Vale", { exact: true }).waitFor();
      await byButton(dialog, "Merge 2 records").click();
      await dialog.getByRole("link", { name: "Recent merges" }).click();
      await page.waitForURL(base + "/entities/review#recent-merges");
      await page.locator("#recent-merges").waitFor();
      assert.ok(!await page.evaluate(() => JSON.parse(localStorage.getItem("graph-recent") || "[]")
        .some(row => row.id === "nb-rowan")));
      await byButton(page, "Manage identity").click();
      await dialog.getByRole("searchbox").fill("Rowan");
      await dialog.getByRole("button", { name: /Rowan Vale/ }).first().click();
      await matches.first().waitFor();
      await dialog.getByRole("searchbox").fill("Alex Example");
      await dialog.getByRole("checkbox", { name: /Alex Example/ }).check();
      await byButton(dialog, "Preview merge (2)").waitFor();
      assert.deepEqual(errors, []);
    } finally {
      await browser.close();
    }
  });
}
