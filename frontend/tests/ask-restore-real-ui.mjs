/** First-submit refresh and a shared reader against the real API and PostgreSQL with a gated query engine (issue #254). */
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";

const base = process.env.UI_TEST_BASE_URL;
const backend = process.env.ASK_TEST_BACKEND;
const artifacts = process.env.UI_TEST_ARTIFACTS;
for (const url of [base, backend]) assert.ok(["127.0.0.1", "localhost"].includes(new URL(url).hostname));
let browser;
before(async () => {
  browser = await chromium.launch({ headless: true });
  if (artifacts) await mkdir(artifacts, { recursive: true });
});
after(() => browser?.close());

const STEP = "Source checks are still running…";

async function reader(t) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  const page = await context.newPage();
  page.setDefaultTimeout(20000);
  return { page, status: page.getByRole("status").filter({ has: page.getByTestId("typing-dots") }) };
}

test("a refreshed first question and a second reader follow one attempt to one saved answer", async t => {
  const first = await reader(t);
  await first.page.goto(`${base}/query`);
  const composer = first.page.getByRole("textbox", { name: "Ask a question", exact: true });
  await first.page.waitForFunction(() => document.getElementById("question") && !document.getElementById("question").disabled);
  await composer.fill("What premium does the synthetic statement list?");
  await composer.press("Enter");
  await first.status.getByText(STEP).waitFor();
  const conversation = await first.page.evaluate(() => JSON.parse(sessionStorage.getItem("ask-tab")).conversation);

  await first.page.reload();
  await first.status.getByText(STEP).waitFor();
  const second = await reader(t);
  await second.page.goto(`${base}/query?conversation=${conversation}`);
  await second.status.getByText(STEP).waitFor();

  assert.equal((await fetch(`${backend}/_test/release`, { method: "POST" })).status, 200);
  for (const { page } of [first, second]) {
    await page.getByRole("article", { name: "Answer" }).waitFor();
    assert.equal(await page.getByRole("heading", { name: "What premium does the synthetic statement list?", exact: true }).count(), 1);
  }
  const counts = await (await fetch(`${backend}/_test/counts`)).json();
  assert.deepEqual(counts, { engine_calls: 1, workers: 1, user_turns: 1, answers: 1 });
  if (artifacts) await second.page.screenshot({ path: `${artifacts}/shared-reader.png` });
});
