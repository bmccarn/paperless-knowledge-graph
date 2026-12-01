/**
 * First-submit refresh and a shared reader (issue #254), then API process replacement and Retry (issue #255),
 * against the real API and PostgreSQL with a gated query engine.
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { test, before, after } from "node:test";
import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";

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
  const { engine_calls, workers, user_turns, answers } = await (await fetch(`${backend}/_test/counts`)).json();
  assert.deepEqual({ engine_calls, workers, user_turns, answers }, { engine_calls: 1, workers: 1, user_turns: 1, answers: 1 });
  if (artifacts) await second.page.screenshot({ path: `${artifacts}/shared-reader.png` });
});

const counts = async () => (await fetch(`${backend}/_test/counts`)).json();
const shownSeconds = async page => Number((await page.locator("[role=status] [aria-hidden].tabular-nums").textContent()).replace(" s", ""));

/** Starts the replacement API process on the same port and schema, and stops it gracefully after the test. */
async function replacement(t) {
  const child = spawn(process.env.PYTHON || "python3",
    ["../tests/ask_browser_server.py", "--port", new URL(backend).port, "--schema", process.env.ASK_TEST_SCHEMA], { stdio: "inherit" });
  const exited = once(child, "exit");
  t.after(async () => { if (child.exitCode === null) { child.kill("SIGTERM"); await exited; } });
  for (const deadline = Date.now() + 45000; Date.now() < deadline; await delay(100)) {
    assert.equal(child.exitCode, null, "Replacement API exited before readiness");
    try { if ((await (await fetch(`${backend}/_fixture`)).json()).fixture === "paperless-ask-real-api-v1") return; } catch { /* starting */ }
  }
  throw new Error("Replacement API not ready");
}

test("a question lost with its API process shows Interrupted to every reader, and Retry runs it once", async t => {
  assert.ok(process.env.ASK_TEST_SCHEMA, "ASK_TEST_SCHEMA names the schema the replacement reuses");
  const QUESTION = "Which policy number does the synthetic renewal show?";
  assert.equal((await fetch(`${backend}/_test/hold`, { method: "POST" })).status, 200);
  const first = await reader(t);
  await first.page.goto(`${base}/query`);
  await first.page.waitForFunction(() => document.getElementById("question") && !document.getElementById("question").disabled);
  const composer = first.page.getByRole("textbox", { name: "Ask a question", exact: true });
  await composer.fill(QUESTION);
  await composer.press("Enter");
  await first.status.getByText(STEP).waitFor();
  const conversation = await first.page.evaluate(() => JSON.parse(sessionStorage.getItem("ask-tab")).conversation);

  // The process ends without shutdown, before the answer is saved. Status reads fail until a replacement answers.
  await fetch(`${backend}/_test/exit`, { method: "POST" });
  await first.status.getByText("Reconnecting…").waitFor();
  await replacement(t);

  // The submitted settings, as saved; the page sends the default model it loaded.
  const api = await (await fetch(`${backend}/conversations/${conversation}/status`)).json();
  assert.deepEqual([api.state, api.mode, api.question.content], ["interrupted", "strict", QUESTION]);
  const interrupted = async page => {
    const outcome = page.getByRole("alert").filter({ hasText: "Interrupted" });
    await outcome.getByText("The query stopped before an answer was saved.", { exact: false }).waitFor();
    assert.equal(await outcome.getByText(`Asked in Strict mode with ${api.model}`, { exact: true }).count(), 1);
    assert.equal(await page.getByRole("heading", { name: QUESTION, exact: true }).count(), 1);
    return outcome.getByRole("button", { name: "Retry" });
  };
  await interrupted(first.page);
  await first.page.reload();
  const firstRetry = await interrupted(first.page);
  const second = await reader(t);
  await second.page.goto(`${base}/query?conversation=${conversation}`);
  const secondRetry = await interrupted(second.page);
  assert.equal((await counts()).engine_calls, 0, "Refresh and a second reader start no model call");

  // A newer question that never reaches the server leaves Retry on the interrupted one.
  const LATER = "Which renewal date does the synthetic notice show?";
  await first.page.route("**/api/query/stream", route => route.abort());
  await composer.fill(LATER);
  await composer.press("Enter");
  await first.page.getByText("The answer failed. Your question was not answered.").waitFor();
  await first.page.unroute("**/api/query/stream");
  assert.equal(await firstRetry.count(), 1);
  // Never accepted, so the composer keeps it to send again; a recovered transcript shows only saved turns.
  assert.equal(await composer.inputValue(), LATER);
  // Unsent drafts: the first reader's equals the retried question, the second reader's differs. Retry keeps both.
  await composer.fill(QUESTION);
  const UNRELATED = "An unrelated unsent draft";
  await second.page.getByRole("textbox", { name: "Ask a question", exact: true }).fill(UNRELATED);

  // The first reader retries by keyboard; the second, still shown Interrupted, retries the same attempt and follows the
  // first one's (tests/test_ask_attempts.py races two retries exactly). One new attempt with a fresh timer.
  await firstRetry.focus();
  await first.page.keyboard.press("Enter");
  await first.status.getByText(STEP).waitFor();
  await secondRetry.click();
  for (const { status } of [first, second]) await status.getByText(STEP).waitFor();
  for (const { page } of [first, second]) assert.ok(await shownSeconds(page) < 5);
  assert.equal((await counts()).engine_calls, 1);

  assert.equal((await fetch(`${backend}/_test/release`, { method: "POST" })).status, 200);
  const order = page => page.locator("h2.question, article[aria-label=Answer]").evaluateAll(nodes => nodes.map(node =>
    node.tagName === "H2" ? node.textContent : node.querySelector("[data-status]")?.getAttribute("data-status")));
  for (const { page } of [first, second]) {
    await page.locator("article[aria-label=Answer] [data-testid=verdict] [data-status]:not([data-status=failed]):not([data-status=interrupted])").waitFor();
    assert.equal(await page.getByRole("heading", { name: QUESTION, exact: true }).count(), 1);
    assert.equal(await page.getByText("Interrupted", { exact: true }).count(), 0);
  }
  assert.equal(await composer.inputValue(), QUESTION);
  assert.equal(await second.page.getByRole("textbox", { name: "Ask a question", exact: true }).inputValue(), UNRELATED);
  // The answer sits on the retried question's turn, above this tab's later unsent question.
  const turns = await order(first.page);
  assert.deepEqual([turns[0], turns[2], turns[3]], [QUESTION, LATER, "failed"]);
  assert.notEqual(turns[1], "failed");
  const after = await counts();
  assert.deepEqual([after.engine_calls, after.workers, after.user_turns, after.answers], [1, 1, 2, 2]);
  assert.deepEqual([after.last_input.question, after.last_input.history, after.last_input.mode, after.last_input.model],
    [QUESTION, [], "strict", api.model]);
  if (artifacts) await second.page.screenshot({ path: `${artifacts}/retried-after-replacement.png` });
});
