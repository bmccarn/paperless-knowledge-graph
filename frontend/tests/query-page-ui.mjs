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
after(() => browser?.close());

for (const running of [false, true]) test(`auto-submit survives reload ${running ? "during" : "after"} the query without resubmitting`, async t => {
  const context = await browser.newContext();
  t.after(() => context.close());
  const identity = await context.request.get(`${base}/api/_fixture`);
  assert.equal((await identity.json()).fixture, "paperless-accuracy-ui-v1");
  await context.request.post(`${base}/api/_fixture/reset`);
  let conversations = 0, queries = 0;
  context.on("request", request => {
    if (request.method() !== "POST") return;
    const pathname = new URL(request.url()).pathname;
    if (pathname === "/api/conversations") conversations++;
    if (pathname === "/api/query/stream") queries++;
  });
  // The fixture records the tracked attempt; "hold" keeps it running until the test finishes it.
  const question = running ? "reload question hold" : "reload question";
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  const started = page.waitForRequest("**/api/query/stream");
  await page.goto(`${base}/query?q=${encodeURIComponent(question)}&keep=yes#answer`);
  await started;
  const answer = page.getByRole("article", { name: "Answer" });
  if (running) await page.getByRole("status").getByText("Synthetic source audit in progress").waitFor();
  else await answer.waitFor();
  await page.reload();
  await page.getByPlaceholder("Ask a question...").waitFor();
  if (running) {
    // The reloaded page follows the running attempt from its status, then shows the saved answer without another Send.
    await page.getByRole("status").getByText("Synthetic source audit in progress").waitFor();
    await context.request.post(`${base}/api/_fixture/attempt`, { data: { finish: "succeed" } });
  }
  await answer.waitFor();
  assert.equal(await page.getByRole("heading", { name: question, exact: true }).count(), 1, "The question shows once");
  await page.waitForLoadState("networkidle");
  assert.equal(conversations, 1, "Reload created another conversation");
  assert.equal(queries, 1, "Reload submitted the same question again");
  assert.equal(new URL(page.url()).searchParams.has("q"), false);
  assert.equal(new URL(page.url()).searchParams.get("keep"), "yes");
  assert.equal(new URL(page.url()).hash, "#answer");
  const consumedUrl = page.url();
  await page.goto(`${base}/documents`);
  await page.goBack();
  await page.waitForLoadState("networkidle");
  const reopened = await context.newPage();
  await reopened.goto(consumedUrl);
  await reopened.waitForLoadState("networkidle");
  assert.equal(conversations, 1, "History or a reopened tab created another conversation");
  assert.equal(queries, 1, "History or a reopened tab resubmitted the question");
  if (artifacts) await page.screenshot({ path: `${artifacts}/reload-${running ? "running" : "completed"}.png` });
});

test("conversation scroll position stays unchanged while typing", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  t.after(() => context.close());
  const identity = await context.request.get(`${base}/api/_fixture`);
  assert.equal((await identity.json()).fixture, "paperless-accuracy-ui-v1");
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  await page.route("**/api/conversations?*", route => route.fulfill({ json: Array.from({ length: 50 }, (_, index) => ({
    id: `conversation-${index}`, title: `Conversation ${index}`, message_count: 0,
  })) }));
  await page.goto(`${base}/query`);
  await page.getByRole("button", { name: "Conversation 49", exact: true }).waitFor();
  const scroll = page.locator("[data-conversation-scroll]").filter({ visible: true });
  const before = await scroll.evaluate(element => {
    element.scrollTop = element.scrollHeight;
    return element.scrollTop;
  });
  assert.ok(before > 0, "The conversation list must overflow");
  await page.getByPlaceholder("Ask a question...").pressSequentially("abc");
  assert.equal(await scroll.evaluate(element => element.scrollTop), before);
  if (artifacts) await page.screenshot({ path: `${artifacts}/conversation-scroll.png` });
});

test("Ask controls expose their labels and one selected mode", async t => {
  const context = await browser.newContext({ viewport: { width: 390, height: 844 } });
  t.after(() => context.close());
  const page = await context.newPage();
  await page.goto(`${base}/query`);
  await page.getByRole("textbox", { name: "Ask a question", exact: true }).waitFor();
  const modes = page.getByRole("group", { name: "Query mode" });
  for (const name of ["Fast", "Deep", "Timeline", "Strict"]) {
    const mode = modes.getByRole("button", { name, exact: true });
    await mode.click();
    assert.equal(await mode.getAttribute("aria-pressed"), "true");
    assert.equal(await modes.locator('[aria-pressed="true"]').count(), 1);
    await mode.click();
    assert.equal(await mode.getAttribute("aria-pressed"), "true", "A mode must remain selected");
  }
  const selected = page.waitForRequest(request => request.url().endsWith("/api/query/stream") && request.method() === "POST");
  const model = page.getByRole("combobox", { name: "Model", exact: true });
  await model.click();
  const selectedName = await page.getByRole("option").last().textContent();
  await page.getByRole("option").last().click();
  await page.getByRole("textbox", { name: "Ask a question", exact: true }).fill("Check selected controls");
  await page.getByRole("button", { name: "Send question", exact: true }).click();
  const payload = (await selected).postDataJSON();
  assert.equal(payload.mode, "strict");
  const response = await context.request.get(`${base}/api/models`);
  const models = (await response.json()).models;
  assert.equal(payload.model, models.find(model => selectedName.startsWith(model.name)).id);
  assert.equal(await page.getByRole("textbox", { name: "Ask a question", exact: true }).evaluate(el => getComputedStyle(el).fontSize), "16px");
  await page.setViewportSize({ width: 768, height: 900 });
  assert.ok(await model.evaluate(el => el.getBoundingClientRect().right <= innerWidth), "Model fits the tablet composer");
});

for (const theme of ["dark", "light"]) test(`${theme} empty Ask fetches only its two visible faces; answers and logs load theirs`, async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await context.addInitScript(theme => localStorage.setItem("theme", theme), theme);
  await context.request.post(`${base}/api/_fixture/reset`);
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  const fonts = [];
  page.on("request", request => { if (request.resourceType() === "font") fonts.push(request.url()); });
  const loaded = () => page.evaluate(async () => {
    await document.fonts.ready;
    return [...document.fonts].filter(font => font.status === "loaded").map(font => `${font.family.replace(/["']/g, "")} ${font.style}`).sort();
  });
  await page.goto(`${base}/query`);
  await page.waitForLoadState("networkidle");
  assert.deepEqual(await loaded(), ["Geist normal", "GeistSerifRegular normal"]);
  assert.equal(fonts.length, 2, `empty Ask requested ${fonts.join(", ")}`);
  const input = page.getByPlaceholder("Ask a question...");
  await input.fill("What does the policy say? margin-claims");
  await input.press("Enter");
  await page.getByRole("article", { name: "Answer" }).last().getByRole("note", { name: "Claim 3 source" }).locator("q").waitFor();
  assert.deepEqual(await loaded(), ["Geist normal", "GeistSerifRegular normal", "Source Serif 4 italic", "Source Serif 4 normal"]);
  await page.goto(`${base}/debug`);
  const log = page.getByRole("region", { name: "Log output", exact: true });
  await log.getByText(/\S/).first().waitFor();
  assert.ok((await loaded()).includes("Geist Mono normal"), "the log did not load Geist Mono");
  assert.match(await log.evaluate(element => getComputedStyle(element).fontFamily), /^["']?Geist Mono/);
});

for (const width of [1440, 390]) test(`conversation delete confirms, cancels, restores focus and reports failure at ${width}px`, async t => {
  const context = await browser.newContext({ viewport: { width, height: 844 } });
  t.after(() => context.close());
  const page = await context.newPage();
  let deleted = 0;
  let failDelete = false;
  let items = [{ id: "controls-test", title: "Test conversation", message_count: 0 }];
  await page.route("**/api/conversations?*", route => route.fulfill({ json: items }));
  await page.route("**/api/conversations/controls-test", async route => {
    assert.equal(route.request().method(), "DELETE");
    deleted++;
    if (!failDelete) items = [];
    await route.fulfill({ status: failDelete ? 500 : 200, json: {} });
  });
  await page.goto(`${base}/query`);
  if (width === 390) await page.getByRole("button", { name: "Open conversations", exact: true }).click();
  const trigger = page.getByRole("button", { name: "Delete Test conversation", exact: true });
  await trigger.click();
  const dialog = page.getByRole("alertdialog", { name: "Delete conversation?" });
  await dialog.waitFor();
  assert.equal(deleted, 0);
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  await dialog.waitFor({ state: "hidden" });
  assert.equal(deleted, 0);
  assert.ok(await trigger.evaluate(el => el === document.activeElement));
  await trigger.click();
  failDelete = true;
  await dialog.getByRole("button", { name: "Delete conversation", exact: true }).click();
  await dialog.getByRole("alert").waitFor();
  assert.equal(deleted, 1);
  assert.ok(await dialog.isVisible());
  failDelete = false;
  await dialog.getByRole("button", { name: "Delete conversation", exact: true }).click();
  await dialog.waitFor({ state: "hidden" });
  await page.getByText("No conversations yet.", { exact: true }).filter({ visible: true }).waitFor();
  assert.equal(deleted, 2);
  assert.ok(await page.getByRole("button", { name: "New conversation", exact: true }).filter({ visible: true }).evaluate(el => el === document.activeElement));
});

test("new phone answers keep the verdict visible and preserve markdown lists", async t => {
  const context = await browser.newContext({ viewport: { width: 390, height: 844 }, reducedMotion: "reduce" });
  t.after(() => context.close());
  const page = await context.newPage();
  await page.route("**/api/query/stream", route => route.fulfill({ contentType: "text/event-stream", body:
    `data: ${JSON.stringify({ type: "complete", answer: "- First item\n- Second item\n\n1. Ordered item\n2. Other item\n\n" + "A long paragraph of synthetic source text.\n\n".repeat(40), sources: [], finalization: { disposition: "unaudited" } })}\n\n` }));
  await page.goto(`${base}/query`);
  const input = page.getByRole("textbox", { name: "Ask a question", exact: true });
  await input.fill("Explain the synthetic list");
  await input.press("Enter");
  const article = page.getByRole("article", { name: "Answer" });
  await article.waitFor();
  await article.locator("ul li").first().waitFor();
  assert.equal(await article.locator("ul li").count(), 2);
  assert.equal(await article.locator("ol li").count(), 2);
  const verdict = await article.getByTestId("verdict").boundingBox();
  const viewport = await page.locator(".app-scroll").boundingBox();
  assert.ok(verdict.y >= viewport.y && verdict.y + verdict.height <= viewport.y + viewport.height, "The verdict must stay visible above the composer");
});

for (const width of [1440, 390]) test(`rename retains focus and deleting the active conversation has a focus target at ${width}px`, async t => {
  const context = await browser.newContext({ viewport: { width, height: 844 } });
  t.after(() => context.close());
  const page = await context.newPage();
  let exists = true;
  let title = "Rename example";
  await page.route("**/api/conversations?*", route => route.fulfill({ json: exists ? [{ id: "rename-test", title, message_count: 0 }] : [] }));
  await page.route("**/api/conversations/rename-test", async route => {
    if (route.request().method() === "PATCH") title = route.request().postDataJSON().title;
    if (route.request().method() === "DELETE") exists = false;
    await route.fulfill({ json: { id: "rename-test", title, messages: [] } });
  });
  await page.goto(`${base}/query`);
  const openHistory = async () => { if (width === 390) await page.getByRole("button", { name: "Open conversations", exact: true }).click(); };
  await openHistory();
  await page.getByRole("button", { name: "Rename Rename example", exact: true }).click();
  let input = page.getByRole("textbox", { name: "Conversation title", exact: true });
  await input.fill("Cancelled title");
  await input.press("Escape");
  if (width === 390) assert.equal(await page.getByRole("dialog", { name: "Conversations", exact: true }).getAttribute("data-state"), "open");
  assert.ok(await page.getByRole("button", { name: "Rename Rename example", exact: true }).evaluate(el => el === document.activeElement));
  await page.getByRole("button", { name: "Rename Rename example", exact: true }).click();
  input = page.getByRole("textbox", { name: "Conversation title", exact: true });
  await input.fill("Saved title");
  await input.press("Enter");
  await page.getByRole("button", { name: "Rename Saved title", exact: true }).waitFor();
  assert.ok(await page.getByRole("button", { name: "Rename Saved title", exact: true }).evaluate(el => el === document.activeElement));
  await page.getByRole("button", { name: "Saved title", exact: true }).click();
  await page.getByRole("textbox", { name: "Ask a question", exact: true }).waitFor();
  await openHistory();
  await page.getByRole("button", { name: "Delete Saved title", exact: true }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete conversation", exact: true }).click();
  await page.getByRole("alertdialog").waitFor({ state: "hidden" });
  assert.ok(await page.locator(":focus").evaluate(el => el !== document.body && el.isConnected && el.getBoundingClientRect().height > 0));
});

test("on a phone the model selector shares the composer row, so the composer is no taller than at desktop width plus one line", async t => {
  const heights = {};
  const longName = "Example reasoning model with a very long provider and version name";
  for (const [width, name] of [[1440, ""], [390, ""], [390, longName]]) {
    const context = await browser.newContext({ viewport: { width, height: 844 } });
    t.after(() => context.close());
    await context.request.post(`${base}/api/_fixture/reset`);
    const page = await context.newPage();
    page.setDefaultTimeout(5000);
    if (name) await page.route("**/api/models", route => route.fulfill({ json: { models: [{ id: "long", name }], default: "long" } }));
    await page.goto(`${base}/query`);
    const model = page.getByRole("combobox", { name: "Model", exact: true });
    await model.waitFor();
    await page.waitForFunction(() => !document.querySelector('[aria-label="Model"]')?.hasAttribute("disabled"));
    const label = page.locator('label[for="question"]');
    const [labelBox, modelBox] = [await label.boundingBox(), await model.boundingBox()];
    assert.ok(modelBox.y < labelBox.y + labelBox.height && labelBox.y < modelBox.y + modelBox.height, `selector beside the label at ${width} px`);
    const composer = await label.evaluate(element => {
      const box = element.closest(".border-t");
      return { height: box.getBoundingClientRect().height, line: parseFloat(getComputedStyle(element).lineHeight) };
    });
    if (name) {
      // A long name stays on one line and ends in an ellipsis.
      const value = await model.locator('[data-slot="select-value"]').evaluate(element => ({
        height: element.getBoundingClientRect().height, line: parseFloat(getComputedStyle(element).lineHeight),
        clipped: element.scrollWidth > element.clientWidth, ellipsis: getComputedStyle(element).textOverflow }));
      assert.ok(value.height <= value.line + 1 && value.clipped && value.ellipsis === "ellipsis", JSON.stringify(value));
    }
    heights[`${width}${name ? "-long" : ""}`] = composer;
  }
  for (const phone of ["390", "390-long"])
    assert.ok(heights[phone].height <= heights[1440].height + heights[1440].line, JSON.stringify(heights));
});

async function draftPage(t, context) {
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  const composer = page.getByRole("textbox", { name: "Ask a question", exact: true });
  // The composer is disabled while a conversation loads or a question is sent.
  const ready = () => page.waitForFunction(() => document.getElementById("question") && !document.getElementById("question").disabled);
  const open = async title => { await page.locator("aside, main").getByRole("button", { name: title, exact: true }).first().click(); await ready(); };
  return { page, composer, ready, open };
}
async function savedConversations(context, ...titles) {
  await context.request.post(`${base}/api/_fixture/reset`);
  const ids = [];
  for (const title of titles) ids.push((await (await context.request.post(`${base}/api/conversations`, { data: { title } })).json()).id);
  return ids;
}
function writes(context) {
  const seen = [];
  context.on("request", request => { if (request.method() !== "GET") seen.push(`${request.method()} ${new URL(request.url()).pathname}`); });
  return seen;
}

test("unsent drafts stay with their conversation in this tab across switching, navigation, refresh and delete", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await savedConversations(context, "Draft A", "Draft B");
  const sent = writes(context);
  const { page, composer, ready, open } = await draftPage(t, context);
  const drafts = { fresh: "New conversation draft\nsecond line\n\n  indented", A: "Draft for A\nline two", B: "Draft for B\n\nline three" };
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill(drafts.fresh);
  await open("Draft A");
  assert.equal(await composer.inputValue(), "", "A conversation without a draft opens empty");
  await composer.fill(drafts.A);
  await open("Draft B");
  await composer.fill(drafts.B);
  await open("Draft A");
  assert.equal(await composer.inputValue(), drafts.A);
  await page.getByRole("link", { name: "Documents", exact: true }).first().click();
  await page.waitForURL("**/documents");
  await page.getByRole("link", { name: "Ask", exact: true }).first().click();
  await composer.waitFor();
  await ready();
  assert.equal(await composer.inputValue(), drafts.A, "Returning to plain Ask reopens this tab's conversation with its draft");
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), drafts.A, "Refresh reopens this tab's conversation with its draft");
  await open("Draft B");
  assert.equal(await composer.inputValue(), drafts.B);
  await page.reload();
  await open("Draft A");
  assert.equal(await composer.inputValue(), drafts.A);

  // A failed open still shows the draft, and the next open restores it.
  let failures = 1;
  await page.route("**/api/conversations/*", route => failures-- > 0 && route.request().method() === "GET" ? route.fulfill({ status: 503, json: {} }) : route.fallback());
  await open("Draft B");
  assert.equal(await composer.inputValue(), drafts.B, "A failed open keeps the draft");
  await open("Draft A");
  await open("Draft B");
  assert.equal(await composer.inputValue(), drafts.B);

  await page.getByRole("button", { name: "New conversation", exact: true }).first().click();
  assert.equal(await composer.inputValue(), "", "New conversation starts a fresh composer");
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), "");
  await open("Draft B");
  assert.equal(await composer.inputValue(), drafts.B, "New conversation keeps saved conversations' drafts");

  assert.deepEqual(sent, [], "Typing and switching sent nothing to the server");
  await page.getByRole("button", { name: "Delete Draft A", exact: true }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete conversation", exact: true }).click();
  await page.getByRole("alertdialog").waitFor({ state: "hidden" });
  const stored = await page.evaluate(() => JSON.stringify(sessionStorage));
  assert.ok(!stored.includes("Draft for A"), "Deleting a conversation removes its draft");
  assert.ok(stored.includes("Draft for B"));
  if (artifacts) await page.screenshot({ path: `${artifacts}/tab-drafts.png` });
});

test("another tab and another browser context open a saved conversation with an empty draft", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  const [id] = await savedConversations(context, "Shared conversation");
  const sent = writes(context);
  const first = await draftPage(t, context);
  await first.page.goto(`${base}/query?conversation=${id}`);
  await first.ready();
  await first.composer.fill("First tab draft\nkept here");
  // The app opens no saved conversation in a new tab, so a new tab gets the link directly.
  const second = await draftPage(t, context);
  await second.page.goto(`${base}/query?conversation=${id}`);
  await second.composer.waitFor();
  assert.equal(await second.composer.inputValue(), "", "The first render of the second tab has no copied draft");
  await second.ready();
  assert.equal(await second.composer.inputValue(), "");
  await second.composer.fill("Second tab draft");
  await first.page.goto(`${base}/query?conversation=${id}`);
  await first.ready();
  assert.equal(await first.composer.inputValue(), "First tab draft\nkept here", "Explicitly opening the conversation restores this tab's draft");
  await second.page.reload();
  await second.open("Shared conversation");
  assert.equal(await second.composer.inputValue(), "Second tab draft");

  const other = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => other.close());
  const third = await draftPage(t, other);
  await third.page.goto(`${base}/query?conversation=${id}`);
  await third.ready();
  assert.equal(await third.composer.inputValue(), "");
  await third.composer.fill("Independent draft");
  await third.open("Shared conversation");
  assert.equal(await third.composer.inputValue(), "Independent draft");
  assert.deepEqual(sent, [], "No draft reached the server");
});

test("a rejected Send keeps its draft and an accepted Send clears only that draft", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await savedConversations(context);
  let streams = 0;
  context.on("request", request => { if (request.method() === "POST" && new URL(request.url()).pathname === "/api/query/stream") streams++; });
  const { page, composer, ready } = await draftPage(t, context);
  const send = () => page.getByRole("button", { name: "Send question", exact: true }).click();
  await page.goto(`${base}/query`);
  await ready();
  const question = "Rejected question\nwith two lines";

  await page.route("**/api/conversations", route => route.request().method() === "POST" ? route.fulfill({ status: 500, json: {} }) : route.fallback());
  await composer.fill(question);
  await send();
  await ready();
  assert.equal(await composer.inputValue(), question, "A failed conversation creation keeps the text");
  assert.equal(streams, 0, "A failed conversation creation sends no question");
  await page.unroute("**/api/conversations");

  let reject = true;
  await page.route("**/api/query/stream", route => reject
    ? route.fulfill({ status: 503, json: { detail: "busy" } })
    : route.fulfill({ contentType: "text/event-stream", body: `data: ${JSON.stringify({ type: "complete", answer: "Synthetic accepted answer", sources: [], follow_up_suggestions: ["Synthetic follow-up?"] })}\n\n` }));
  await send();
  await page.getByText("busy", { exact: true }).waitFor();
  await ready();
  assert.equal(await composer.inputValue(), question, "A rejected Send keeps the text");
  await page.getByRole("list", { name: "Saved conversations" }).getByRole("listitem").first().waitFor();
  reject = false;
  await page.getByRole("group", { name: "Query mode" }).getByRole("button", { name: "Deep", exact: true }).click();
  const retried = page.waitForRequest("**/api/query/stream");
  await page.getByRole("button", { name: "Retry", exact: true }).last().click();
  assert.equal((await retried).postDataJSON().mode, "deep", "Retry uses the mode chosen after the failure");
  await page.getByText("Synthetic accepted answer").waitFor();
  await ready();
  assert.equal(await composer.inputValue(), "", "An accepted Retry of the draft clears it");
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), "", "Refresh reopens the answered conversation with no draft");

  await composer.fill(question);
  await send();
  await page.getByText("Synthetic accepted answer").waitFor();
  await ready();
  assert.equal(await composer.inputValue(), "", "Acceptance clears the submitted draft");
  await composer.fill("Unrelated text\nstill typing");
  await page.getByRole("button", { name: "Synthetic follow-up?", exact: true }).click();
  await page.getByText("Synthetic accepted answer").nth(1).waitFor();
  await ready();
  assert.equal(await composer.inputValue(), "Unrelated text\nstill typing", "A suggestion keeps unrelated composer text");
  await page.reload();
  await ready();
  // Only the unrelated text remains; both accepted drafts are gone.
  const drafts = await page.evaluate(() => Object.values(JSON.parse(sessionStorage.getItem("ask-drafts"))));
  assert.deepEqual(drafts, ["Unrelated text\nstill typing"]);
});

test("a draft link fills the composer once and a returning draft never sends", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await savedConversations(context);
  const sent = writes(context);
  const { page, composer, ready } = await draftPage(t, context);
  await page.goto(`${base}/query?draft=${encodeURIComponent("Linked draft question")}`);
  await ready();
  assert.equal(await composer.inputValue(), "Linked draft question");
  assert.equal(new URL(page.url()).searchParams.has("draft"), false);
  await composer.press("End");
  await composer.press("Shift+Enter");
  await composer.pressSequentially("more");
  await page.reload();
  await ready();
  await page.waitForLoadState("networkidle");
  assert.equal(await composer.inputValue(), "Linked draft question\nmore");
  assert.deepEqual(sent, [], "A draft link and a returning draft send nothing");
});

test("a draft link keeps unsent typed text and fills only an empty composer", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await savedConversations(context, "Draft A");
  const sent = writes(context);
  const { page, composer, ready, open } = await draftPage(t, context);
  const typed = "Typed question\nkept", linked = "What are my current insurance policies?";
  const followLink = async () => {
    await page.goto(`${base}/hubs`);
    await page.getByRole("link", { name: linked, exact: true }).click();
    await page.waitForURL(url => url.pathname === "/query");
    await composer.waitFor();
  };
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill(typed);
  await open("Draft A");
  await composer.fill("A draft");

  await followLink();
  assert.equal(await composer.inputValue(), typed, "The first render keeps the typed text");
  await ready();
  await page.waitForFunction(() => !new URL(location.href).searchParams.has("draft"));
  assert.equal(await composer.inputValue(), typed, "The draft link does not replace typed text");
  await page.reload();
  await ready();
  assert.equal(await composer.inputValue(), typed);
  await open("Draft A");
  assert.equal(await composer.inputValue(), "A draft", "The draft link leaves a saved conversation's draft alone");

  await page.getByRole("button", { name: "New conversation", exact: true }).first().click();
  await followLink();
  await ready();
  await page.waitForFunction(() => !new URL(location.href).searchParams.has("draft"));
  assert.equal(await composer.inputValue(), linked, "An empty composer takes the link text");
  await page.reload();
  await ready();
  await page.waitForLoadState("networkidle");
  assert.equal(await composer.inputValue(), linked);
  await open("Draft A");
  assert.equal(await composer.inputValue(), "A draft");
  assert.deepEqual(sent, [], "Neither path sends a question or a draft");
});

test("a slow earlier conversation list cannot hide a conversation created by Send", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  await savedConversations(context);
  const { page, composer, ready } = await draftPage(t, context);
  let release, first = true;
  const held = new Promise(resolve => { release = resolve; });
  t.after(release);
  let delivered;
  const staleDelivered = new Promise(resolve => { delivered = resolve; });
  await page.route("**/api/conversations?*", async route => {
    if (!first) return route.fallback();
    first = false;
    // Capture the empty list now and deliver it after the Send's refresh.
    const stale = await route.fetch();
    await held;
    await route.fulfill({ response: stale }).catch(() => {});
    delivered();
  });
  await page.route("**/api/query/stream", route => route.fulfill({ status: 503, json: {} }));
  await page.goto(`${base}/query`);
  await ready();
  await composer.fill("Question saved before rejection");
  await page.getByRole("button", { name: "Send question", exact: true }).click();
  const items = page.getByRole("list", { name: "Saved conversations" }).getByRole("listitem");
  await items.first().waitFor();
  release();
  await staleDelivered;
  // Let the page handle the stale response before counting.
  await page.evaluate(() => new Promise(requestAnimationFrame));
  assert.equal(await items.count(), 1, "The slow first list must not replace the newer one");
  assert.equal(await composer.inputValue(), "Question saved before rejection");
});

test("a failed conversation or model listing says so, retries on its own and keeps drafts and the server default", async t => {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  t.after(() => context.close());
  const page = await context.newPage();
  const requests = { conversations: 0, models: 0 };
  let failConversations = true, failModels = true, emptyConversations = false, payload;
  await page.route("**/api/conversations?*", route => {
    requests.conversations++;
    if (failConversations) return route.fulfill({ status: 503, json: {} });
    return route.fulfill({ json: emptyConversations ? [] : [{ id: "listed", title: "Listed conversation", message_count: 0 }] });
  });
  await page.route("**/api/models", route => {
    requests.models++;
    if (failModels) return route.fulfill({ status: 503, json: {} });
    return route.fulfill({ json: { models: [{ id: "a", name: "Model A" }, { id: "b", name: "Model B" }], default: "a" } });
  });
  // The send below saves nothing in the shared synthetic backend.
  await page.route("**/api/conversations", route => route.request().method() === "POST" ? route.fulfill({ json: { id: "sent" } }) : route.fallback());
  await page.route("**/api/query/stream", route => { payload = route.request().postDataJSON(); return route.fulfill({ status: 503, json: {} }); });
  await page.goto(`${base}/query`);
  const unavailable = page.getByText("Conversations unavailable", { exact: true }).filter({ visible: true });
  const modelsUnavailable = page.getByText("Models unavailable", { exact: true }).filter({ visible: true });
  await unavailable.waitFor();
  await modelsUnavailable.waitFor();
  if (artifacts) await page.screenshot({ path: `${artifacts}/list-errors.png` });
  assert.equal(await page.getByText("No conversations yet.", { exact: true }).count(), 0, "An outage must not look like an empty history");
  const composer = page.getByRole("textbox", { name: "Ask a question", exact: true });
  await composer.fill("Draft kept through the outage");

  // Retry of the conversations alone asks for conversations only.
  const before = { ...requests };
  failConversations = false;
  await page.getByRole("button", { name: "Retry loading conversations", exact: true }).click();
  await page.getByRole("button", { name: "Listed conversation", exact: true }).waitFor();
  assert.equal(await unavailable.count(), 0);
  assert.equal(requests.models, before.models, "Retrying conversations must not reload models");
  await modelsUnavailable.waitFor();

  // A send with no model list uses the server default: the request names no model.
  const streamed = page.waitForResponse(response => new URL(response.url()).pathname === "/api/query/stream");
  await page.getByRole("button", { name: "Send question", exact: true }).click();
  await streamed;
  assert.equal(payload.question, "Draft kept through the outage");
  assert.equal(payload.model, undefined, "Without models the request omits the model, so the server chooses");
  failModels = false;
  const beforeModels = { ...requests };
  await page.getByRole("button", { name: "Retry loading models", exact: true }).click();
  const picker = page.getByRole("combobox", { name: "Model", exact: true });
  await page.waitForFunction(() => document.querySelector('[aria-label="Model"]')?.textContent?.includes("Model A"));
  assert.equal(await modelsUnavailable.count(), 0);
  assert.equal(requests.conversations, beforeModels.conversations, "Retrying models must not reload conversations");
  await picker.click();
  await page.getByRole("option", { name: "Model B", exact: true }).waitFor();
  await page.keyboard.press("Escape");

  // A successful empty list keeps the normal empty state.
  await page.route("**/api/conversations?*", route => route.fulfill({ json: [] }));
  const listed = page.waitForResponse(response => new URL(response.url()).pathname === "/api/conversations");
  await page.reload();
  await listed;
  await page.getByText("No conversations yet.", { exact: true }).filter({ visible: true }).waitFor();
  assert.equal(await unavailable.count(), 0);
});
