/** Own the synthetic backend and production frontend for repeatable browser checks. */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { cp } from "node:fs/promises";
import { createServer } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import path from "node:path";

const frontend = fileURLToPath(new URL("..", import.meta.url));
const children = [];
const artifacts = path.resolve(process.env.UI_TEST_ARTIFACTS || path.join(frontend, ".browser-artifacts"));
async function freePort() {
  const server = createServer();
  server.listen(0, "127.0.0.1"); await once(server, "listening");
  const port = server.address().port;
  await new Promise(resolve => server.close(resolve));
  return port;
}
function start(command, args, env = {}) {
  const child = spawn(command, args, { cwd: frontend, stdio: "inherit", env: { ...process.env, ...env } });
  // Register the exit promise immediately so early startup failures are observed.
  child.done = new Promise(resolve => {
    child.once("error", error => { console.error(error); resolve(1); });
    child.once("exit", code => resolve(code ?? 1));
  });
  children.push(child);
  return child;
}
async function ready(url, child, fixture = "paperless-accuracy-ui-v1") {
  const deadline = Date.now() + 45000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode) throw new Error("Test server exited before readiness");
    try {
      const result = await fetch(url, { signal: AbortSignal.timeout(1000) });
      if (result.ok && (await result.json()).fixture === fixture) return;
    } catch { /* wait for the owned listener */ }
    await delay(100);
  }
  throw new Error(`Synthetic fixture not ready: ${url}`);
}
async function cleanup() {
  await Promise.all(children.map(async child => {
    if (child.exitCode !== null || child.signalCode) return;
    child.kill("SIGTERM");
    const stopped = await Promise.race([child.done.then(() => true), delay(5000, false, { ref: false })]);
    if (!stopped) { child.kill("SIGKILL"); await child.done; }
  }));
}
for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, () => {
  void cleanup().finally(() => process.exit(1));
});
// The real-API Ask check needs PostgreSQL on localhost, which the backend CI job has; it runs only that check.
// Suite names as arguments run only those suites; "visual" names the screenshot stage. No names runs everything.
const only = process.argv.slice(2).filter(arg => !arg.startsWith("--"));
const ran = [];
const realApiOnly = process.argv.includes("--real-api-only");
assert.ok(!(realApiOnly && only.length), "Use --real-api-only or suite names, not both");
/** Starts the standalone frontend against a backend and waits for that backend's identity through the proxy. */
async function frontendFor(backend, fixture) {
  const uiPort = await freePort();
  const base = `http://127.0.0.1:${uiPort}`;
  // Match the runtime layout and entry point used by the frontend Dockerfile.
  await cp(path.join(frontend, ".next/static"), path.join(frontend, ".next/standalone/.next/static"), { recursive: true });
  await cp(path.join(frontend, "public"), path.join(frontend, ".next/standalone/public"), { recursive: true });
  const ui = start(process.execPath, [".next/standalone/server.js"],
    { BACKEND_URL: backend, NEXT_TELEMETRY_DISABLED: "1", HOSTNAME: "127.0.0.1", PORT: String(uiPort) });
  await ready(`${base}/api/_fixture`, ui, fixture);
  return base;
}
try {
  let failed = false;
  if (process.env.STORAGE_TEST_DSN && (!only.length || only.includes("ask-restore-real-ui"))) {
    ran.push("ask-restore-real-ui");
    const apiPort = await freePort();
    // The check replaces this process with another on the same port and schema.
    const schema = `ask_browser_${process.pid}_${apiPort}`;
    const api = start(process.env.PYTHON || "python3", ["../tests/ask_browser_server.py", "--port", String(apiPort), "--schema", schema]);
    const backend = `http://127.0.0.1:${apiPort}`;
    await ready(`${backend}/_fixture`, api, "paperless-ask-real-api-v1");
    const check = start(process.execPath, ["--test", "tests/ask-restore-real-ui.mjs"], {
      UI_TEST_BASE_URL: await frontendFor(backend, "paperless-ask-real-api-v1"), ASK_TEST_BACKEND: backend, ASK_TEST_SCHEMA: schema,
      UI_TEST_ARTIFACTS: path.join(artifacts, "ask-restore-real-ui"),
    });
    if (await check.done !== 0) { console.error("ask-restore-real-ui failed"); failed = true; }
  } else if (realApiOnly) {
    throw new Error("--real-api-only needs STORAGE_TEST_DSN");
  }
  if (!realApiOnly) {
    const fixturePort = await freePort();
    const fixture = start(process.env.PYTHON || "python3", ["tests/accuracy_fixture.py", "--port", String(fixturePort)]);
    const backend = `http://127.0.0.1:${fixturePort}`;
    await ready(`${backend}/_fixture`, fixture);
    const base = await frontendFor(backend, "paperless-accuracy-ui-v1");
    for (const suite of ["command-palette-ui", "document-detail-ui", "shell-ui", "page-titles-ui", "design-reference-ui", "query-page-ui", "ask-restore-ui", "answer-states-ui", "dashboard-status-ui", "completion-ui", "documents-ui", "accuracy-ui", "graph-support-ui", "graph-zoom-ui", "graph-neighborhood-ui", "graph-phone-ui", "graph-phone-tabs-ui", "graph-cross-links-ui", "graph-explore-ui", "graph-url-state-ui", "graph-inspector-ui", "record-names-ui", "graph-table-ui", "graph-filters-ui", "graph-path-ui", "graph-overview-ui", "graph-overview-follow-ui", "graph-overview-density-ui", "graph-overview-mentions-ui", "graph-responsive-ui", "graph-timeline-ui", "hubs-ui", "logs-ui", "entity-review-ui", "identity-review-ui", "tokens-type-ui", "gallery-ui", "states-categories-ui", "claim-prose-ui", "paperless-links-ui"]) {
      const args = ["command-palette-ui", "logs-ui", "document-detail-ui", "shell-ui", "page-titles-ui", "query-page-ui", "ask-restore-ui", "answer-states-ui", "completion-ui", "documents-ui", "dashboard-status-ui", "tokens-type-ui", "gallery-ui", "states-categories-ui", "claim-prose-ui", "paperless-links-ui", "graph-inspector-ui", "record-names-ui", "identity-review-ui"].includes(suite) ? ["--test", `tests/${suite}.mjs`] : [`tests/${suite}.mjs`];
      if (only.length && !only.includes(suite)) continue;
      ran.push(suite);
      const check = start(process.execPath, args, {
        UI_TEST_BASE_URL: base, UI_TEST_ARTIFACTS: path.join(artifacts, suite),
      });
      if (await check.done !== 0) { console.error(`${suite} failed`); failed = true; }
    }
    if (!only.length || only.includes("visual")) {
      ran.push("visual");
      const visual = start(process.execPath, ["node_modules/playwright/cli.js", "test", "--config", "tests/visual.config.mjs"], {
        UI_TEST_BASE_URL: base, UI_TEST_ARTIFACTS: path.join(artifacts, "visual"),
      });
      if (await visual.done !== 0) failed = true;
    }
    assert.deepEqual(only.filter(name => !ran.includes(name)), [], "Unknown browser suites");
  }
  assert.equal(failed, false, "Browser checks failed; see artifacts");
} finally {
  await cleanup();
}
