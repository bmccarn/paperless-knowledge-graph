/** Own the synthetic backend and production frontend for repeatable browser checks. */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { cp } from "node:fs/promises";
import { createServer } from "node:net";
import { availableParallelism } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { shardOf } from "./shards.mjs";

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
function start(command, args, env = {}, buffered = false) {
  const child = spawn(command, args, { cwd: frontend, stdio: buffered ? ["ignore", "pipe", "pipe"] : "inherit", env: { ...process.env, ...env } });
  // Parallel checks print their whole output at the end, so suites do not mix.
  if (buffered) {
    const output = [];
    child.stdout.on("data", chunk => output.push(chunk));
    child.stderr.on("data", chunk => output.push(chunk));
    child.once("close", () => process.stdout.write(Buffer.concat(output)));
  }
  // Register the exit promise immediately so early startup failures are observed.
  child.done = new Promise(resolve => {
    child.once("error", error => { console.error(error); resolve(1); });
    child.once(buffered ? "close" : "exit", code => resolve(code ?? 1));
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
// The real-API Ask check needs PostgreSQL on localhost, which the real-API CI job has; it runs only that check.
const realApiOnly = process.argv.includes("--real-api-only");
const suites = ["command-palette-ui", "document-detail-ui", "shell-ui", "page-titles-ui", "design-reference-ui", "query-page-ui", "ask-restore-ui", "answer-states-ui", "dashboard-status-ui", "completion-ui", "documents-ui", "accuracy-ui", "graph-support-ui", "graph-zoom-ui", "graph-neighborhood-ui", "graph-phone-ui", "graph-phone-tabs-ui", "graph-cross-links-ui", "graph-explore-ui", "graph-url-state-ui", "graph-inspector-ui", "record-names-ui", "graph-table-ui", "graph-filters-ui", "graph-path-ui", "graph-overview-ui", "graph-overview-follow-ui", "graph-overview-density-ui", "graph-overview-mentions-ui", "graph-responsive-ui", "graph-timeline-ui", "hubs-ui", "logs-ui", "entity-review-ui", "identity-review-ui", "tokens-type-ui", "gallery-ui", "states-categories-ui", "claim-prose-ui", "paperless-links-ui"];
// These suites use node:test.
const testRunnerSuites = ["command-palette-ui", "logs-ui", "document-detail-ui", "shell-ui", "page-titles-ui", "query-page-ui", "ask-restore-ui", "answer-states-ui", "completion-ui", "documents-ui", "dashboard-status-ui", "tokens-type-ui", "gallery-ui", "states-categories-ui", "claim-prose-ui", "paperless-links-ui", "graph-inspector-ui", "record-names-ui", "identity-review-ui"];
const visuals = ["desktop-dark", "desktop-light", "phone-dark", "phone-light"].map(project => `visual-${project}`);
// Suite names as arguments run only those suites; "visual" names the screenshot stage in all four projects.
const realApiSuite = "ask-restore-real-ui";
const names = process.argv.slice(2).filter(argument => !argument.startsWith("--")).flatMap(name => name === "visual" ? visuals : [name]);
const all = [...suites, ...visuals];
assert.ok(!(realApiOnly && names.length), "Use --real-api-only or suite names, not both");
const unknown = names.filter(name => name !== realApiSuite && !all.includes(name));
if (unknown.length) throw new Error(`Unknown browser suite: ${unknown.join(", ")}. Choose from: ${[...all, "visual", realApiSuite].join(", ")}`);
// CI splits the checks over runners: --shard=2/6 takes the second of six parts of similar length.
const shard = process.argv.find(argument => argument.startsWith("--shard="))?.slice("--shard=".length) ?? "1/1";
const [part, parts] = shard.split("/").map(Number);
if (!(Number.isInteger(part) && Number.isInteger(parts) && part >= 1 && part <= parts)) throw new Error(`Invalid shard: ${shard}`);
const selected = shardOf(names.length ? names.filter(name => name !== realApiSuite) : all, part, parts);
// CI runners and performance gates run one check at a time. Each parallel job owns a fixture and a frontend.
const jobs = Number(process.env.UI_TEST_JOBS)
  || (process.env.CI || process.env.UI_PERF_GATE === "1" ? 1 : Math.max(1, Math.min(4, Math.floor(availableParallelism() / 4))));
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
  if (process.env.STORAGE_TEST_DSN && (!names.length || names.includes(realApiSuite))) {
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
  } else if (realApiOnly || names.includes(realApiSuite)) {
    throw new Error(`${realApiSuite} needs STORAGE_TEST_DSN`);
  }
  if (!realApiOnly) {
    // The visual projects take longest, so parallel jobs start with them.
    const queue = jobs > 1 ? [...selected].sort((a, b) => visuals.includes(b) - visuals.includes(a)) : [...selected];
    const servers = [];
    for (let job = 0; job < Math.min(jobs, selected.length); job++) {
      const fixturePort = await freePort();
      const fixture = start(process.env.PYTHON || "python3", ["tests/accuracy_fixture.py", "--port", String(fixturePort)]);
      const backend = `http://127.0.0.1:${fixturePort}`;
      await ready(`${backend}/_fixture`, fixture);
      servers.push({ backend, base: await frontendFor(backend, "paperless-accuracy-ui-v1") });
    }
    await Promise.all(servers.map(async ({ backend, base }) => {
      for (let suite; (suite = queue.shift());) {
        // Suites share a job's fixture, so each one starts from its initial state.
        assert.ok((await fetch(`${backend}/_fixture/reset`, { method: "POST" })).ok, "Fixture reset failed");
        const args = visuals.includes(suite)
          ? ["node_modules/playwright/cli.js", "test", "--config", "tests/visual.config.mjs", "--project", suite.slice("visual-".length)]
          : testRunnerSuites.includes(suite) ? ["--test", `tests/${suite}.mjs`] : [`tests/${suite}.mjs`];
        const started = Date.now();
        const check = start(process.execPath, args, {
          UI_TEST_BASE_URL: base, UI_TEST_ARTIFACTS: path.join(artifacts, suite),
        }, jobs > 1);
        if (await check.done !== 0) { console.error(`${suite} failed`); failed = true; }
        console.log(`${suite} took ${Math.round((Date.now() - started) / 1000)} s`);
      }
    }));
  }
  assert.equal(failed, false, "Browser checks failed; see artifacts");
} finally {
  await cleanup();
}
