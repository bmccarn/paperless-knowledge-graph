# Validation and audit workflow

## Local checks

The backend image uses Python 3.12 and the frontend uses Node 24 LTS. Package manifests and lockfiles define the exact dependency versions.

- Install backend dependencies: `python -m pip install --require-hashes -r requirements.lock` in an isolated Python 3.12 environment.
- Offline backend behavior regressions: `python -m unittest discover -s tests -t . -v`. Tests explicitly configure synthetic local-only clients; database integration requires opt-in disposable datastore URLs.

- Parse Python without importing application modules or opening connections: `python3 -c 'import ast,pathlib; files=[*pathlib.Path("app").glob("*.py"),*pathlib.Path("scripts").glob("*.py")]; [ast.parse(p.read_text(),filename=str(p)) for p in files]; print(f"Parsed {len(files)} Python files")'`.
- Install frontend dependencies from the lockfile: `npm --prefix frontend ci`.
- Lint: `npm --prefix frontend run lint`.
- Graph data regressions: `npm --prefix frontend test`.
- Type check: `npm --prefix frontend run typecheck`.
- Build: `npm --prefix frontend run build`. The layout downloads Google Fonts, so a build needs network access unless fonts have been made local.
- Production browser contracts: after building, install Chromium with `cd frontend && npx --no-install playwright install chromium`, then run `npm --prefix frontend run test:browser` from the repo root. The runner owns a localhost-only synthetic backend and the standalone frontend, closes them on exit, and stores evidence under `frontend/.browser-artifacts/` (override with `UI_TEST_ARTIFACTS`). CI installs Chromium's Linux dependencies too. The suite covers conversation isolation, document refresh, graph loading, source inspection, feedback and domain browsing; it does not call production models.
- While iterating, run only the suites the change affects: `npm --prefix frontend run test:browser -- graph-zoom-ui graph-table-ui`. `visual` names the screenshot stage. Outside CI the runner checks up to four suites at once, each job with its own backend and frontend; `UI_TEST_JOBS=1` runs them one at a time. CI runs every suite when a pull request changes the frontend. Run one full browser suite per machine at a time: concurrent suites compete for the CPU and GPU, which lowers the frame rates that the graph overview suites measure.
- Check patch whitespace: `git diff --check`.

Graph browsing has frontend regression tests and an opt-in real-Neo4j suite in `tests/test_graph_browser.py`; see [graph validation](../audits/graph-validation.md). Query delivery, extraction, ingestion, review decisions, feedback and cache behavior have offline regression tests. Those controlled fixtures validate acceptance rules and failure handling; measuring model accuracy requires a reviewed corpus. Record failing checks with their existing error counts; do not silently weaken rules to make them pass.

Pull requests and `main` pushes run backend behavior checks offline and against disposable local Neo4j/APOC, pgvector PostgreSQL and Redis services, plus frontend regressions, lint, type checks, advisory checks, a production build and production browser contracts. The identity policy matrix can also run without application dependencies: `python3 -m unittest tests.test_entity_policy -v`. These CI services use synthetic fixtures only, never production credentials or workloads. Image publication on `main` requires every validation job. See [dependency and delivery validation](../specs/dependency-and-delivery-validation.md) for the checked dependency refresh and local validation evidence, and [completion closure](../audits/2026-09-04-completion-closure.md) for the C01–C08 regression results.

## Integration checks

Use disposable local datastores and Paperless from `examples/README.md`. Importing backend modules constructs configured clients; Redis I/O is lazy and async callers offload it. Application startup initializes databases. Tests set `KG_ENV_FILE` empty and use synthetic configuration. Inspect the target configuration before running the application.

- `python3 scripts/api_smoke_tests.py --base-url http://localhost:8484` checks status endpoints and posts a quick query by default, so it may incur model usage. `--mutating` also starts a sync.
- `python3 scripts/kg_exact_drift_audit.py --base-url http://localhost:8484` checks exact ID drift. `--repair` mutates derived state.
- `python3 scripts/delete_stale_entity_embeddings.py --postgres-dsn <dsn> --neo4j-uri <uri>` lists entity embedding rows whose entity UUID is no longer in Neo4j. Run it once to remove rows that earlier versions left behind. `--apply` deletes the listed rows. Read the passwords from `PGPASSWORD` and `NEO4J_PASSWORD`.
- `KG_ENV_FILE= python -m scripts.backfill_entity_embeddings --postgres-dsn "$POSTGRES_DSN" --neo4j-uri "$NEO4J_URI" --batch-size 100` reports named, non-Document nodes without an entity vector row, with counts by label. A node contributes to each of its labels but counts once in the total. Set `PGPASSWORD` and `NEO4J_PASSWORD` through runtime secret references. The default dry run makes no writes, schema changes or embedding requests. Add `--apply` to generate and insert missing vectors, for a named node only when a remaining document's evidence quotes its name, from its name and type only because its stored name and description can hold text of a purged document, and for a record node from its own fields, using `LITELLM_URL`, `LITELLM_API_KEY` and `EMBEDDING_MODEL`. Existing rows remain unchanged, including concurrent inserts. Rerun the dry run after applying. Pause ingestion and entity review during the backfill for a stable cross-store comparison. Nodes without a UUID or a nonempty name are outside this entity vector report, except record nodes (`MedicalResult`, `FinancialItem`, `InsurancePolicy`, `Contract`, `Address`): the backfill names them from their fields in memory and never writes to Neo4j, and a record with no usable field stays out. A named node that no remaining document quotes, including an unsupported review anchor, is outside this report and stays without a vector.
- `KG_ENV_FILE= python -m scripts.backfill_record_display_names --neo4j-uri "$NEO4J_URI"` reports record nodes that have no `name` and no `display_name`, with counts by label, and how many have no usable field. Set `NEO4J_PASSWORD` through a runtime secret reference. The default dry run writes nothing. `--apply` sets `display_name` only on those nodes; it never changes `name`, an existing `display_name` or any other property, so a rerun updates nothing. Run it before the embedding backfill. New record nodes get `display_name` and a vector when ingestion writes them.
- `python3 -m scripts.measure_redis_cache --redis-url redis://127.0.0.1:6379/15` counts Redis round trips and elapsed time per cache operation. It refuses non-local hosts. See [Redis cache round trips](../audits/2026-12-09-redis-cache-round-trips.md).
- `python3 -m scripts.measure_entity_resolution --neo4j-bolt bolt://127.0.0.1:7687 --postgres-dsn postgresql://postgres@127.0.0.1:5432/kg_test` seeds 5,000 Person nodes and reports Neo4j queries, rows read, PostgreSQL commands and wall time per document for the real resolver. It refuses non-local hosts and removes only its own nodes and schema. See [entity candidate lookup](../audits/2026-12-09-entity-candidate-lookup.md).
- `python3 scripts/eval_harness.py --base-url http://localhost:8484` runs query evaluations, requires the expected document corpus, and may incur model usage.

## Audit evidence

Start with recent history and follow the affected data paths through callers, storage, and frontend consumers. For each finding, record the trigger, practical consequence, exact source location, recommended change, and a behavior check. Report measured timings separately from performance hypotheses.

Prioritize data integrity and incorrect answers, then reliability, performance, and maintainability. Capture architecture candidates using `improve-codebase-architecture` and `codebase-design`; use `code-review` for a specified commit/branch diff and a known spec.

## Screenshot and accessibility checks

The browser runner's visual projects use `playwright/test` against the same synthetic
backend and frontend. `tests/visual.spec.mjs` captures one main state per existing
page and the component gallery in desktop dark, desktop light, phone dark and phone
light. Dialogs, expanded rows and final answers are additional captures without
screenshot gates. Each capture attaches its axe violations,
incomplete results and visible text below 12 px to the HTML comparison report.

CI runs in `mcr.microsoft.com/playwright:v1.65.1-noble`. Screenshots use a fixed
clock, UTC, en-US, device scale factor 1, loaded fonts, disabled animation and
seeded graph randomness. The shared Playwright configuration disables partial rasterization
with `--disable-partial-raster` for both comparison and baseline updates. Chromium
159.0.8154.6 produced intermittent differences at antialiased edges with partial
rasterization enabled, even with identical layout and fonts. Do not create application
baselines on a developer machine. Recheck capture determinism when the pinned
Playwright image changes.

The rasterization check on 2026-11-15 compared 30 complete capture runs with all
40 CI-generated baselines: 1,200 byte-identical PNGs and zero differing pixels.
The runs used the pinned image digest from `tests/visual-policy.mjs`, Node
24.22.3 and Chromium 159.0.8154.6. Three independent containers each ran ten
captures of every gated image, with one worker per run. The ordinary and manual
jobs use the same capture settings. The [baseline run](https://github.com/bmccarn/paperless-knowledge-graph/actions/runs/43704770403)
contains the reviewed images and comparison report.

Without the flag, three complete runs of the same commit differed on Document,
Documents, Graph and Logs: 3–45 pixels per affected image, usually one RGB level
at rounded edges. A 30-capture Logs probe had identical element bounds and styles
but one 23-pixel difference. Disabling GPU rasterization, LCD text, Skia runtime
optimizations or the new screenshot surface did not eliminate the differences.
Disabling partial rasterization did. Chromium's
[`IsPartialRasterEnabled`](https://chromium.googlesource.com/chromium/src/+/refs/tags/159.0.8154.6/content/browser/gpu/compositor_util.cc#446)
reads the flag directly. The zero-pixel comparison rule is unchanged.

CI enables screenshot comparison with `UI_VISUAL_GATE` set to `"1"` and the
approved CI-generated images in the repository. Comparison uses zero differing pixels
and zero per-pixel threshold. Missing baselines fail without writing files.

To update baselines, dispatch **Container Images** on the ticket branch with
`update_visual_baselines` selected. Download the `visual-baselines` artifact,
review the `browser-comparison-0` artifact, and copy approved images into
`frontend/tests/baselines/`. Commit the images in the ticket PR. Run ordinary CI
again after the commit. The manual update never publishes application images.
CI splits the browser checks over six runners of similar length, using the times in `frontend/tests/shards.mjs`. Each uploads a `browser-comparison-<n>` artifact.
Together they include `visual-<project>/comparison/index.html`, captures,
expected images and differences. CI uploads it even when a browser check fails.

`frontend/tests/accessibility-exceptions.json` records existing violations by
rule, route, state, affected targets and issue number. New targets and violations
fail. Remove a page's exceptions when its redesign fixes them; do not disable a
whole axe rule. `font-size` is the visible-text check and has the same exception
policy while the existing pages are converted. Incomplete axe results are reported
for review and do not fail the run.
