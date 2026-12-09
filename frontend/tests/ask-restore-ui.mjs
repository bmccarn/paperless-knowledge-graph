/** Ask restores a running question from its tracked attempt status (issue #254), against the synthetic fixture. */
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";

const base = process.env.UI_TEST_BASE_URL || "http://127.0.0.1:3006";
const artifacts = process.env.UI_TEST_ARTIFACTS;
assert.ok(["127.0.0.1", "localhost"].includes(new URL(base).hostname));
let browser;
before(async () => {
  browser = await chromium.launch({ headless: true });
  if (artifacts) await mkdir(artifacts, { recursive: true });
});
after(() => browser?.close());

const STEP = "Synthetic source audit in progress";
const FAILED = "The answer failed. Your question was not answered.";
const SAVED_FAILURE = "The query failed. Please try again.";

/** A context that counts question sends, conversation creations and title generations. */
async function counted(t, options = {}) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, ...options });
  t.after(() => context.close());
  const counts = { streams: 0, conversations: 0, titles: 0, payloads: [] };
  context.on("request", request => {
    if (request.method() !== "POST") return;
    const path = new URL(request.url()).pathname;
    if (path === "/api/query/stream") { counts.streams++; counts.payloads.push(request.postDataJSON()); }
    if (path === "/api/conversations") counts.conversations++;
    if (path === "/api/generate-title") counts.titles++;
  });
  return { context, counts };
}

async function askPage(context) {
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  const composer = page.getByRole("textbox", { name: "Ask a question", exact: true });
  const ready = () => page.waitForFunction(() => document.getElementById("question") && !document.getElementById("question").disabled);
  // The Ask progress line, not the sidebar's service status.
  const status = page.getByRole("status").filter({ has: page.getByTestId("typing-dots") });
  return { page, composer, ready, status };
}

const control = (context, data) => context.request.post(`${base}/api/_fixture/attempt`, { data });
const attemptStatus = async (context, conversation) =>
  (await context.request.get(`${base}/api/conversations/${conversation}/status`)).json();
const currentConversation = page => page.evaluate(() => JSON.parse(sessionStorage.getItem("ask-tab") || "{}").conversation);
const shownSeconds = async page => Number((await page.locator("[role=status] [aria-hidden].tabular-nums").textContent()).replace(" s", ""));

for (const away of ["refresh", "documents"]) test(`a held question survives ${away} with its step, settings and server elapsed time`, async t => {
  // A browser wall clock one hour ahead must not move the timer.
  const { context, counts } = await counted(t);
  await context.addInitScript(() => {
    const now = Date.now.bind(Date);
    Date.now = () => now() + 3_600_000;
  });
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await page.getByRole("group", { name: "Query mode" }).getByRole("button", { name: "Deep", exact: true }).click();
  await composer.fill("Which premium applies? hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  const conversation = await currentConversation(page);
  await control(context, { step: "Checking the January statement" });

  if (away === "refresh") {
    await page.reload();
  } else {
    await page.getByRole("link", { name: "Documents", exact: true }).first().click();
    await page.waitForURL("**/documents");
    await delay(8000);
    await page.getByRole("link", { name: "Ask", exact: true }).first().click();
  }
  await status.getByText("Checking the January statement").waitFor();
  assert.equal(await page.getByRole("heading", { name: "Which premium applies? hold", exact: true }).count(), 1, "The question shows once");
  await page.getByText("Deep · Synthetic model", { exact: true }).waitFor();
  assert.equal(await page.getByRole("button", { name: "Send question", exact: true }).isDisabled(), true, "Send waits for the running question");
  await delay(1500);
  const server = (await attemptStatus(context, conversation)).elapsed_ms / 1000;
  const shown = await shownSeconds(page);
  assert.ok(Math.abs(shown - server) <= 1, `timer ${shown} s, server ${server} s`);
  if (away === "documents") assert.ok(shown >= 8, `the timer counts the time away (${shown} s)`);

  await control(context, { step: "Writing the answer" });
  await status.getByText("Writing the answer").waitFor();
  await control(context, { finish: "succeed" });
  const answer = page.getByRole("article", { name: "Answer" });
  await answer.waitFor();
  await answer.getByRole("list").first().waitFor();
  await ready();
  assert.equal(counts.streams, 1, "Restoring never sends the question again");
  assert.equal(counts.titles, 0, "An arriving reader starts no title generation");
  if (artifacts) await page.screenshot({ path: `${artifacts}/restored-${away}.png` });
});

test("a saved conversation link follows the same attempt in another context; plain Ask in a fresh context is new", async t => {
  const { context, counts } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const first = await askPage(context);
  await first.page.goto(`${base}/query`);
  await first.ready();
  await first.composer.fill("Shared question hold");
  await first.composer.press("Enter");
  await first.status.getByText(STEP).waitFor();
  const conversation = await currentConversation(first.page);

  const { context: other, counts: otherCounts } = await counted(t);
  const second = await askPage(other);
  await second.page.goto(`${base}/query?conversation=${conversation}`);
  await second.status.getByText(STEP).waitFor();
  await control(context, { step: "Shared step" });
  await first.status.getByText("Shared step").waitFor();
  await second.status.getByText("Shared step").waitFor();
  await control(context, { finish: "succeed" });
  for (const reader of [first, second]) {
    await reader.page.getByRole("article", { name: "Answer" }).waitFor();
    assert.equal(await reader.page.getByRole("heading", { name: "Shared question hold", exact: true }).count(), 1);
  }
  assert.equal(otherCounts.streams + otherCounts.titles + otherCounts.conversations, 0, "The second reader only reads");
  assert.equal(counts.streams, 1);

  const fresh = await askPage(other);
  await fresh.page.goto(`${base}/query`);
  await fresh.ready();
  await fresh.page.getByText("Ask a question about your documents.").waitFor();
  assert.equal(await fresh.page.getByRole("heading", { name: "Shared question hold" }).count(), 0, "Plain Ask in a fresh context opens a new conversation");

  // A different explicit conversation, then New conversation, each replace the tab destination.
  const otherId = (await (await context.request.post(`${base}/api/conversations`, { data: { title: "Other" } })).json()).id;
  await first.page.goto(`${base}/query?conversation=${otherId}`);
  await first.ready();
  assert.equal(await currentConversation(first.page), otherId);
  await first.page.reload();
  await first.ready();
  assert.equal(await first.page.getByRole("heading", { name: "Shared question hold" }).count(), 0);
  await first.page.getByRole("button", { name: "New conversation", exact: true }).first().click();
  await first.page.reload();
  await first.ready();
  assert.equal(await currentConversation(first.page), undefined);
  await first.page.getByText("Ask a question about your documents.").waitFor();
});

test("restoring blocks Send, a losing race keeps its draft, and a lost response recovers by a read", async t => {
  const { context, counts } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill("Winning question hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  const conversation = await currentConversation(page);
  const firstAttempt = (await attemptStatus(context, conversation)).attempt_id;

  // Send stays disabled while the history and status reads are out, and a failed history read reconnects.
  let historyFailures = 1;
  await page.route(`**/api/conversations/${conversation}`, route => historyFailures-- > 0
    ? route.fulfill({ status: 502, json: { detail: "Backend request failed" } }) : route.fallback());
  let releaseStatus;
  const statusHeld = new Promise(resolve => { releaseStatus = resolve; });
  t.after(releaseStatus);
  await page.route("**/api/conversations/*/status*", async route => { await statusHeld; await route.fallback(); });
  await page.reload();
  await status.getByText("Reconnecting…").waitFor();
  assert.equal(await composer.isDisabled(), true);
  await page.getByRole("heading", { name: "Winning question hold", exact: true }).waitFor();
  assert.equal(await composer.isDisabled(), true);
  assert.equal(await page.getByRole("button", { name: "Send question", exact: true }).isDisabled(), true);
  releaseStatus();
  await page.unroute("**/api/conversations/*/status*");
  await status.getByText(STEP).waitFor();

  // Another reader sends while the first question runs: it follows the running attempt and keeps its question.
  const { context: other } = await counted(t);
  const loser = await askPage(other);
  await loser.page.goto(`${base}/query?conversation=${conversation}`);
  await loser.status.getByText(STEP).waitFor();
  await control(context, { finish: "succeed" });
  await loser.page.getByRole("article", { name: "Answer" }).waitFor();
  await loser.ready();
  await loser.composer.fill("Racing question hold");
  // The first reader starts another attempt in the conversation before the second reader sends.
  await ready();
  await composer.fill("Second winner hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  const conflict = loser.page.waitForResponse(response => response.url().endsWith("/api/query/stream") && response.status() === 409);
  await loser.composer.press("Enter");
  await conflict;
  await loser.status.getByText(STEP).waitFor();
  assert.equal(await loser.page.getByRole("heading", { name: "Racing question hold" }).count(), 0, "The losing question is not shown as sent");
  await loser.page.getByRole("heading", { name: "Second winner hold", exact: true }).waitFor();
  // A saved pending ID of a finished attempt must not hide a newer running attempt from this tab.
  const winnerTab = await askPage(context);
  await winnerTab.page.goto(`${base}/query`);
  await winnerTab.page.evaluate(([conversation, id]) => sessionStorage.setItem("ask-tab", JSON.stringify({ conversation,
    pending: { [conversation]: { id, question: "Winning question hold", mode: "strict" } } })), [conversation, firstAttempt]);
  await winnerTab.page.reload();
  await winnerTab.status.getByText(STEP).waitFor();
  assert.equal(await winnerTab.composer.isDisabled(), true);
  await control(context, { finish: "succeed" });
  await loser.page.getByRole("heading", { name: "Second winner hold", exact: true }).waitFor();
  await loser.ready();
  assert.equal(await loser.composer.inputValue(), "Racing question hold", "The losing question stays as an editable draft");

  // Accepted, but the response is lost: the page reads the attempt instead of sending again.
  await page.route("**/api/query/stream", async route => {
    void context.request.post(route.request().url(), { data: route.request().postDataJSON(), timeout: 60000 }).catch(() => {});
    await delay(300);
    await route.abort();
  });
  await composer.fill("Lost response hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  await control(context, { finish: "succeed" });
  await page.getByRole("heading", { name: "Lost response hold", exact: true }).waitFor();
  await page.getByRole("article", { name: "Answer" }).nth(2).waitFor();
  await ready();
  assert.equal(await composer.inputValue(), "", "A recovered question is no longer a draft");
  assert.equal(await page.getByText(FAILED).count(), 0);

  // Never accepted: the question and settings stay, and Retry rechecks with the same submission ID.
  // The send happens before the model list loads, so it omits the model; the resend must still match it.
  await page.unroute("**/api/query/stream");
  await page.route("**/api/query/stream", route => route.abort());
  let releaseModels;
  const modelsHeld = new Promise(resolve => { releaseModels = resolve; });
  t.after(releaseModels);
  await page.route("**/api/models", async route => { await modelsHeld; await route.fallback(); });
  await page.reload();
  await ready();
  await page.getByRole("group", { name: "Query mode" }).getByRole("button", { name: "Timeline", exact: true }).click();
  await composer.fill("Unconfirmed question");
  await composer.press("Enter");
  await page.getByText(FAILED).waitFor();
  await ready();
  assert.equal(await composer.inputValue(), "Unconfirmed question");
  releaseModels();
  await page.unroute("**/api/models");
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), "Unconfirmed question", "A refresh rechecks and keeps the unconfirmed question");
  assert.equal(await page.getByRole("group", { name: "Query mode" }).getByRole("button", { name: "Timeline", exact: true }).getAttribute("aria-pressed"), "true");
  // An edit made after the failed send survives a refresh.
  await composer.fill("Edited after the failure");
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), "Edited after the failure");
  await composer.fill("Unconfirmed question");
  // An unconfirmed send in another conversation keeps this conversation's submission ID.
  await page.getByRole("button", { name: "New conversation", exact: true }).first().click();
  await composer.fill("Other conversation question");
  await composer.press("Enter");
  await page.getByText(FAILED).waitFor();
  await ready();
  await page.goto(`${base}/query?conversation=${conversation}`);
  await ready();
  assert.equal(await composer.inputValue(), "Unconfirmed question");
  // The edit is newer than the failed send, so the settings are chosen again with it.
  await page.getByRole("group", { name: "Query mode" }).getByRole("button", { name: "Timeline", exact: true }).click();
  await page.unroute("**/api/query/stream");
  await composer.press("Enter");
  await page.getByRole("heading", { name: "Unconfirmed question", exact: true }).waitFor();
  await ready();
  const ids = counts.payloads.filter(body => body.question === "Unconfirmed question").map(body => body.submission_id);
  assert.equal(ids.length, 2);
  assert.equal(ids[0], ids[1], "The deliberate resend reuses the submission ID");
  const models = counts.payloads.filter(body => body.question === "Unconfirmed question").map(body => body.model);
  assert.deepEqual(models, [undefined, undefined], "The resend keeps the original model field");
});

test("an outcome reached while away shows on its own turn, and reads resume after a transport error", async t => {
  const { context, counts } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill("What premium does the January statement list?");
  await composer.press("Enter");
  await page.getByRole("article", { name: "Answer" }).waitFor();
  await ready();
  const titles = counts.titles;

  await composer.fill("Failing question hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  await page.goto(`${base}/documents`);
  // The reader was away, so it sees the saved public failure, not the live stream error.
  await control(context, { finish: "fail", message: "model route unavailable" });
  await page.goto(`${base}/query`);
  const failedTurn = page.getByRole("article", { name: "Answer" }).nth(1);
  await failedTurn.getByText(SAVED_FAILURE, { exact: true }).waitFor();
  const turns = await page.locator("h2.question, article[aria-label=Answer]").evaluateAll(nodes => nodes.map(node => node.tagName === "H2" ? node.textContent : node.textContent.includes("The query failed") ? "failed" : "answer"));
  assert.deepEqual(turns, ["What premium does the January statement list?", "answer", "Failing question hold", "failed"]);
  assert.equal(await page.getByText(/Connection lost/).count(), 0, "A failure is not shown as a lost connection (issue #76)");
  assert.equal(await page.getByText("model route unavailable").count(), 0, "A reader that was away sees only the saved failure");
  assert.equal(await failedTurn.getByRole("button", { name: "Retry" }).count(), 1, "The latest tracked failure offers Retry");
  await ready();
  await composer.fill("What premium does the January statement list?");
  await composer.press("Enter");
  await page.getByRole("article", { name: "Answer" }).nth(2).waitFor();
  assert.equal(await failedTurn.getByRole("button", { name: "Retry" }).count(), 0, "A newer answer supersedes the failed attempt's Retry");
  await ready();

  // A transport error shows Reconnecting, then status reads resume and the answer arrives with its citations.
  await composer.fill("Away success hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  await page.goto(`${base}/documents`);
  await page.route("**/api/conversations/*/status*", route => route.fulfill({ status: 502, json: { detail: "Backend request failed" } }));
  await page.goto(`${base}/query`);
  await status.getByText("Reconnecting…").waitFor();
  await page.unroute("**/api/conversations/*/status*");
  await status.getByText(STEP).waitFor();
  await control(context, { finish: "succeed" });
  const answer = page.getByRole("article", { name: "Answer" }).last();
  await page.getByRole("heading", { name: "Away success hold", exact: true }).waitFor();
  await answer.getByRole("list").first().waitFor();
  await ready();
  assert.equal(counts.streams, 4, "Reconnecting never sends the question again");
  assert.equal(counts.titles, titles, "An arriving reader starts no title generation");
});

test("a stream error shows its reason once, and a second reader sees only the saved failure (issue #76)", async t => {
  const { context, counts } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill("Reported failure hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  const conversation = await currentConversation(page);
  await control(context, { finish: "fail", message: "model route unavailable" });
  const failedTurn = page.getByRole("article", { name: "Answer" });
  await failedTurn.getByText("model route unavailable", { exact: true }).waitFor();
  await ready();
  assert.equal(await page.getByText("model route unavailable").count(), 1, "The reason shows once");
  assert.equal(await page.getByText(/Connection lost|still be processing|Reconnecting/).count(), 0, "A reported failure is not a lost connection");
  assert.equal(await failedTurn.getByRole("button", { name: "Retry" }).count(), 1, "A tracked failure offers Retry");
  assert.equal(counts.streams, 1);

  const { context: other } = await counted(t);
  const second = await askPage(other);
  await second.page.goto(`${base}/query?conversation=${conversation}`);
  await second.page.getByRole("article", { name: "Answer" }).getByText(SAVED_FAILURE, { exact: true }).waitFor();
  assert.equal(await second.page.getByText("model route unavailable").count(), 0, "A second reader sees only the saved failure");
});

test("a reported failure shows its reason while the attempt status cannot be read", async t => {
  const { context } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await page.route("**/api/conversations/*/status*", route => route.fulfill({ status: 502, json: { detail: "Backend request failed" } }));
  await composer.fill("Status down hold");
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  await control(context, { finish: "fail", message: "model route unavailable" });
  const failedTurn = page.getByRole("article", { name: "Answer" });
  await failedTurn.getByText("model route unavailable", { exact: true }).waitFor();
  // Reads keep failing for a while: no progress line, and no Reconnecting notice beside the reason.
  await delay(2500);
  assert.equal(await status.count(), 0, "The progress line is hidden once the stream reported the failure");
  assert.equal(await page.getByText("Reconnecting…").count(), 0);
  await page.unroute("**/api/conversations/*/status*");
  await failedTurn.getByRole("button", { name: "Retry" }).waitFor();
  await ready();
  assert.equal(await page.getByText("model route unavailable").count(), 1, "The reason shows once");
});

test("a rejection without a detail shows the generic failure, not its status text", async t => {
  const { context } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await page.route("**/api/query/stream", route => route.fulfill({ status: 503, json: {} }));
  await composer.fill("Rejected without detail");
  await composer.press("Enter");
  await page.getByText(FAILED).waitFor();
  assert.equal(await page.getByText("Service Unavailable").count(), 0);
});

test("a rejected request shows its detail while the attempt status cannot be read", async t => {
  const { context } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  await page.route("**/api/conversations/*/status*", route => route.fulfill({ status: 502, json: { detail: "Backend request failed" } }));
  await page.route("**/api/query/stream", route => route.fulfill({ status: 404, json: { detail: "Conversation not found" } }));
  await composer.fill("Rejected with status down");
  await composer.press("Enter");
  await page.getByText("Conversation not found", { exact: true }).waitFor();
  assert.equal(await status.count(), 0, "No progress line beside a final rejection");
});

test("a proxy 502 after the server saved a failure shows the saved failure, not the proxy's detail", async t => {
  const { context } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  // The status read is held, so the proxy's detail has a chance to show before the saved failure arrives.
  let release;
  const held = new Promise(resolve => { release = resolve; });
  t.after(() => release());
  await page.route("**/api/conversations/*/status*", async route => { await held; await route.fallback(); });
  // The server runs the question to a saved failure; the response then reaches the page as a 502.
  await page.route("**/api/query/stream", async route => {
    await context.request.post(route.request().url(), { data: route.request().postDataJSON() });
    await route.fulfill({ status: 502, json: { detail: "Backend request failed" } });
  });
  await composer.fill("Run stream-error synthetic scenario");
  await composer.press("Enter");
  await page.getByRole("heading", { name: "Run stream-error synthetic scenario", exact: true }).waitFor();
  await delay(1500);
  assert.equal(await page.getByText("Backend request failed").count(), 0, "The proxy's detail waits for the saved attempt");
  release();
  await page.getByRole("article", { name: "Answer" }).getByText(SAVED_FAILURE, { exact: true }).waitFor();
  await ready();
  assert.equal(await page.getByText("Backend request failed").count(), 0);
});

test("Retry of a tracked failure reuses its turn and keeps a matching unsent draft through acceptance and reload", async t => {
  const { context, counts } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  const QUESTION = "Retry draft hold";
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill(QUESTION);
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  await control(context, { finish: "fail" });
  const retry = page.getByRole("article", { name: "Answer" }).getByRole("button", { name: "Retry" });
  await retry.waitFor();
  await ready();
  // An independent draft with the same text as the saved question: Retry runs the saved question, not this draft.
  await composer.fill(QUESTION);
  await retry.click();
  await status.getByText(STEP).waitFor();
  await page.reload();
  await status.getByText(STEP).waitFor();
  await control(context, { finish: "succeed" });
  await page.getByRole("article", { name: "Answer" }).getByRole("list").first().waitFor();
  await ready();
  assert.equal(await composer.inputValue(), QUESTION, "Acceptance and restore keep the independent draft");
  assert.equal(await page.getByRole("heading", { name: QUESTION, exact: true }).count(), 1, "Retry adds no turn");
  assert.equal(counts.payloads[1].retry_of, counts.payloads[0].submission_id);
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), QUESTION);
  assert.equal(counts.streams, 2);
});

test("a slow conversation cannot overwrite the next one, and missing or legacy conversations open cleanly", async t => {
  const { context } = await counted(t);
  await context.request.post(`${base}/api/_fixture/reset`);
  await context.request.post(`${base}/api/_fixture/saved-answers`);
  const rows = await (await context.request.get(`${base}/api/conversations`)).json();
  const [slow, legacy] = [rows[0], rows.find(row => row.title === "Legacy answer without finalization")];
  const { page, composer, ready } = await askPage(context);
  await page.goto(`${base}/query`);
  await ready();
  let release;
  const held = new Promise(resolve => { release = resolve; });
  t.after(release);
  await page.route(`**/api/conversations/${slow.id}`, async route => { await held; await route.fallback(); });
  await page.route(`**/api/conversations/${slow.id}/status*`, async route => { await held; await route.fallback(); });
  await page.getByRole("button", { name: slow.title, exact: true }).first().click();
  await page.getByRole("button", { name: legacy.title, exact: true }).first().click();
  await ready();
  await composer.fill("Draft for the legacy conversation");
  release();
  await delay(500);
  assert.equal(await currentConversation(page), legacy.id);
  assert.equal(await composer.inputValue(), "Draft for the legacy conversation");
  assert.equal(await page.getByRole("article", { name: "Answer" }).count(), 1, "Legacy history opens with its existing messages");
  await page.getByText("The January statement lists a premium of $25.").waitFor();

  await page.goto(`${base}/query?conversation=deleted-conversation`);
  const alert = page.getByRole("alert").filter({ hasText: "This conversation was deleted or is no longer available." });
  await alert.waitFor();
  await alert.getByRole("button", { name: "Start a new conversation", exact: true }).click();
  await page.getByText("Ask a question about your documents.").waitFor();
  assert.equal(await currentConversation(page), undefined);
});

for (const width of [1440, 390]) test(`a restored question fits at ${width}px with a long step and model, and announces steps only`, async t => {
  const longModel = "synthetic-model-with-an-exceptionally-long-identifier-for-layout-checks";
  const { context } = await counted(t, { viewport: { width, height: 844 } });
  await context.request.post(`${base}/api/_fixture/reset`);
  const { page, composer, ready, status } = await askPage(context);
  await page.route("**/api/models", route => route.fulfill({ json: { models: [{ id: longModel, name: "Synthetic model with an exceptionally long descriptive name that must wrap" }], default: longModel } }));
  await page.goto(`${base}/query`);
  await ready();
  const question = "First line of a multiline question\nSecond line that keeps going with more words hold";
  await composer.fill(question);
  await composer.press("Enter");
  await status.getByText(STEP).waitFor();
  const longStep = "Checking every statement against the source documents, including the long renewal notice and its attachments, before writing";
  await control(context, { step: longStep });
  await page.reload();
  await status.getByText(longStep).waitFor();
  await page.getByText(/Strict · Synthetic model with an exceptionally long/).waitFor();
  const overflow = await page.evaluate(() => [...document.querySelectorAll("main *")].filter(el => {
    const box = el.getBoundingClientRect();
    return box.width && box.right > document.documentElement.clientWidth + 1;
  }).map(el => el.outerHTML.slice(0, 80)));
  assert.deepEqual(overflow, [], "Nothing overflows horizontally");
  // The live region holds the step, not the ticking seconds or the settings line.
  const announced = () => status.evaluate(el => [...el.childNodes].filter(node => !(node instanceof Element && node.getAttribute("aria-hidden"))).map(node => node.textContent).join("|"));
  const before = await announced();
  await delay(2200);
  assert.equal(await announced(), before, "Timer ticks are silent");
  assert.ok(before.includes(longStep) && !before.includes("Synthetic model"));
  if (artifacts) await page.screenshot({ path: `${artifacts}/restored-long-${width}.png`, fullPage: true });
  await control(context, { finish: "succeed" });
  await page.getByRole("article", { name: "Answer" }).waitFor();
  await ready();
  await composer.focus();
  await page.keyboard.press("Shift+Tab");
  assert.ok(await page.evaluate(() => document.activeElement !== document.body), "Keyboard focus moves from the composer");
});
