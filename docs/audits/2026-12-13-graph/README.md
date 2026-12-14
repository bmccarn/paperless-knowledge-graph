# Graph exploration and application audit

A duplicate relationship could occupy two places in Paths, hide a route and inflate an entity’s link count. Search could open the wrong namesake. Ask could rank an unrelated passage above an exact match. The revised code corrects these cases and adds regression tests.

I compared the working tree with `60ead051e03489c6b03a6ba6e6d5e4de31b61240`. I used synthetic records and questions. The tests supplied model responses locally. The tests used the production frontend build and disposable local databases. No step read or changed a personal archive.

[Evidence and retrieval](#evidence-and-retrieval) covers which documents reach a reader. [Graph navigation](#graph-navigation) covers the six views. [Other workflows](#other-workflows) covers documents, index updates, identity review, answers and logs. [Measured cost](#measured-cost) separates function timings from complete database requests. [Verification](#verification) lists the checks and their limits.

## Evidence and retrieval

The source links below point to the revised code. Each row describes a failure mode and the check for the fix.

| Trigger and consequence | Change | Check |
| --- | --- | --- |
| Two stored edges share a source, type and target. Focus and the subgraph listed a link twice. Overview could call one document both stated and inferred. | [Graph reads](../../../app/graph.py#L39) now merge in a fixed order by directed key. [Overview](../../../app/graph.py#L1098) combines reverse directions only for the pair it draws. [Link support](../../../app/graph_fields.py#L12) reuses the same records. | [Neo4j reads from both ends](../../../tests/test_graph_relationships.py#L222) and [pair support](../../../tests/test_graph_overview.py#L61) |
| Parallel edges inflated a count from three to four. Paths could repeat one route, hide another and miss stated support in older records. | [Node counts](../../../app/graph.py#L1647) count a directed link once. [Paths](../../../app/graph.py#L1550) merges its documents and ranks unique routes. A document with conflicting flags stays inferred. A second, stated source makes the link mixed. | [Counts](../../../tests/test_graph_relationships.py#L237), [route order](../../../tests/test_graph_relationships.py#L245) and [mixed records and compact JSON](../../../tests/test_graph_relationships.py#L293) |
| A neighbor lacked a graph ID. Focus or a path through that neighbor could fail the entire request. | [Focus](../../../app/graph.py#L1231) and Paths skip neighbors that the graph cannot identify. Other links remain available. | [Missing graph ID](../../../tests/test_graph_relationships.py#L261) |
| Confidence or inference changes without a new document ID. Readers could continue through pages with conflicting evidence. | The [relationship version](../../../app/graph.py#L1157) includes each document's inference flag and confidence, even for excluded rows. A version change restarts pagination. | [Confidence change](../../../tests/test_graph_relationships.py#L138) and [archive pagination](../../../frontend/tests/graph-overview-follow-ui.mjs) |
| A relationship has both explicit records and older source IDs. The browser could miss a document or attach aggregate evidence to the wrong document. | [Relationship details](../../../frontend/src/lib/graph-data.ts#L79) prefer explicit records, use the scalar source only for an absent record, then fill bare IDs without borrowing quotes. The [evidence strip](../../../frontend/src/components/graph/evidence-shelf.tsx#L15) names its owner. A link no longer offers one endpoint's full document list as more evidence. | [Mixed records](../../../frontend/tests/graph-data.test.mjs) and [selected links](../../../frontend/tests/graph-cross-links-ui.mjs) |
| Documents store dates in several formats. A raw timestamp or a non-ISO date could disappear from a calendar comparison. | [Source dates](../../../app/graph.py#L51) and [indexed dates](../../../app/graph.py#L600) use the same calendar key as document sorting. The [browser](../../../frontend/src/lib/answer-state.ts#L91) displays dates without a time zone conversion. Missing dates stay unknown. | [Stored date formats](../../../tests/test_graph_browser.py#L162) |
| An exact document or entity search contains `%`, `_` or a backslash. PostgreSQL could interpret the input as a pattern. | [Literal search](../../../app/embeddings.py#L22) escapes the exact substring branch. Similarity search still receives the original text. | [Literal characters in both searches](../../../tests/test_storage_integrity.py#L42) |
| A query contains a short code. A substring such as “vin” in “living” could boost the wrong type. A late exact match could lose solely because of its position. | [Full-document ranking](../../../app/query.py#L1669) scores complete terms, including compact codes. Ties keep document order. [Reranking](../../../app/query.py#L2043) reuses the query terms. [Freshness checks](../../../app/query.py#L1965) recognize W-2 and K-1. [Evidence scoring](../../../app/evidence.py#L291) counts units that end in punctuation. | [Short codes and false boosts](../../../tests/test_query_path.py#L44), [units](../../../tests/test_evidence_inputs.py#L25) and [controlled ranking cases](check-ranking.py) |
| Ask could read “lease” in “please”, “signed” in “assigned” or “bill” in “billiard”. The last example caused an unrelated mortgage search. | [Routing](../../../app/evidence.py#L78) recognizes complete terms, adjacent words and common plurals. [Entity selection](../../../app/query.py#L1095) and [payment follow-ups](../../../app/query.py#L448) use those terms. [Exact matches](../../../app/evidence.py#L349) normalize accents and keep non-Latin words. | [Languages](../../../tests/test_evidence_inputs.py#L10), [domain and evidence budget](../../../tests/test_evidence_inputs.py#L17), [entity types](../../../tests/test_query_path.py#L142) and [follow-ups](../../../tests/test_query_path.py#L160) |
| A later search finds the same passage with a better score. The merge discarded the improvement. Source assembly could then display a different excerpt from the highest-ranked one. | [Context merging](../../../app/query.py#L1403) preserves the best score per channel and graph discovery. [Source assembly](../../../app/query.py#L1795) follows reranked order. The [answer cache version](../../../app/query.py#L63) excludes answers from the old ranking policy. | [Repeated hits and source order](../../../tests/test_query_path.py#L19) |
| Four independent document and entity lookups ran one after another. | [Light retrieval](../../../app/query.py#L958) overlaps the four requests. The [request owner](../../../app/query.py#L96) cancels and drains unfinished work. | [Concurrent lookups and channel order](../../../tests/test_query_path.py#L63) |

### Controlled ranking results

I wrote these probes to exercise known defects after identifying the fixes. Each ranking case puts the only matching passage last. The script repeats the same distractor for the long case. A pass means the matching passage ranked first.

| Check | Base | Revised |
| --- | ---: | ---: |
| Codes and keywords, one distractor | 7 of 16 | 16 of 16 |
| Codes and keywords, 150 distractors | 0 of 16 | 16 of 16 |
| Names, one distractor | 1 of 7 | 7 of 7 |
| Names, 150 distractors | 0 of 7 | 7 of 7 |
| Correct type received a boost | 4 of 4 | 4 of 4 |
| Unrelated substring avoided a boost | 0 of 4 | 4 of 4 |
| Sensitive query triggered a freshness check | 7 of 10 | 10 of 10 |

The cases include W-2, K1, VA, VIN, EIN, IRS, Lab, car, policy, orchid, license, TSH, QR, BX-17, PO/98 and 1099. The names include Müller, José with a decomposed accent, 青空商店, 台北, София, دبي and Ελένη. The four unrelated terms are “first”, “living”, “collaboration” and “care”. The results cover ranking and routing rules. Measuring retrieval recall, extraction quality and answer correctness requires an independently labeled archive and model runs.

### Existing development questions

I pooled the 21 documents from the [12 development cases](../../../evals/reliability/question-development-r2.json). Each document supplied one passage. For each question, I counted documents from the same case. Case membership approximates topical relevance. A passage can mention the right topic without answering the question.

| Passage ranking | Base | Revised |
| --- | ---: | ---: |
| A document from the same case ranked first | 8 of 12 | 11 of 12 |
| A document from the same case ranked in the first three | 12 of 12 | 12 of 12 |
| Same-case documents in the first ten | 19 of 21 | 20 of 21 |

Reversing document ID order gave the same totals. On `capacity-history`, another case's equipment form ranked ahead of all three sources. One treatment document still ranked below tenth place.

With equal initial scores, the combined reranker placed a same-case document first for 11 questions in both versions. All 21 case documents ranked in the first ten. Reversing the input changed some ties. These numbers describe a fixed candidate pool. They cannot measure what the search index missed.

## Graph navigation

| Where the reader got stuck | Change | Check |
| --- | --- | --- |
| An exact name could fall behind many partial results. Searches also dropped some non-Latin words and short codes. | [Graph relevance](../../../app/graph.py#L1013) puts matching names and display names first. The [search terms](../../../app/graph.py#L321) retain words such as 青空商店 and codes such as W-2. The [browser](../../../frontend/src/lib/graph-landing.ts#L37) checks the first two eligible names before opening a unique match. | [Exact names](../../../tests/test_graph_browser.py#L129), [forms and scripts](../../../tests/test_graph_browser.py#L147) and [a duplicate among partial names](../../../frontend/tests/completion-ui.mjs#L442) |
| Hovering or focusing a selected neighbor's link highlighted the central entity. | The [neighbor inspector](../../../frontend/src/components/graph/entity-inspector.tsx#L275) now highlights the selected neighbor. The link direction still reads from the neighbor's perspective. | [Keyboard and pointer checks](../../../frontend/tests/graph-cross-links-ui.mjs#L162) |
| Document references or hidden owner rows could crowd real names out of the first page. A single apparent match on an incomplete page could open too early. | [Search](../../../frontend/src/lib/api.ts#L345) counts every server row toward the offset. [Graph search](../../../frontend/src/components/graph/graph-landing.tsx#L111) cancels old requests, supports keyboard paging and keeps the active result visible. [Opening a name](../../../frontend/src/components/graph/graph-landing.tsx#L339) requires an unambiguous result. | [Match selection](../../../frontend/tests/graph-landing.test.mjs), [search and URL state](../../../frontend/tests/graph-url-state-ui.mjs) and [command palette](../../../frontend/tests/command-palette-ui.mjs) |
| On a large hub, labels and controls could cover other targets. Inspecting a neighbor could reset the camera. Reset filters could take the place of Filters during a load. | [Focus](../../../frontend/src/components/graph/neighborhood-view.tsx#L313) separates controls on compact screens. The [canvas](../../../frontend/src/components/graph/force-graph-client.tsx#L651) prioritizes both endpoints. A [hit test](../../../frontend/src/components/graph/force-graph-client.tsx#L815) makes names selectable and expands touch targets to 44 px. [Filters](../../../frontend/src/components/graph/graph-filters.tsx#L93) reserve the button's place and disable it until counts arrive. | [Phone taps and overlaps](../../../frontend/tests/graph-phone-ui.mjs), [zoom](../../../frontend/tests/graph-zoom-ui.mjs), [filters](../../../frontend/tests/graph-filters-ui.mjs) and [neighbor selection](../../../frontend/tests/graph-cross-links-ui.mjs) |
| Showing more filtered neighbors repeatedly sorted the same large family. | [Neighbor placement](../../../frontend/src/lib/graph-layout.ts#L86) and [family ranking](../../../frontend/src/lib/graph-inspector.ts#L89) compute sort keys once. [Expansion](../../../frontend/src/lib/graph-filters.ts#L106) uses binary search to find how many slots to add. [Label placement](../../../frontend/src/lib/graph-encoding.ts#L162) checks obstacles and placed labels without copying both lists on every try. | [Layout](../../../frontend/tests/graph-layout.test.mjs), [labels](../../../frontend/tests/graph-encoding.test.mjs) and [timing harness](measure-graph.cjs) |
| In Explore, a long branch name could hide the route back to the starting entity. | The [branch layout](../../../frontend/src/lib/graph-explore.ts#L75) and [exploration trail](../../../frontend/src/components/graph/explore-view.tsx) keep expansions and their counts together. The reader can collapse a branch or browse its entities as a list. | [Expansion, collapse and long names](../../../frontend/tests/graph-explore-ui.mjs) |
| Adjacent months could occupy the same point. Links beyond the drawing limit were difficult to distinguish in Table. | [Timeline](../../../frontend/src/lib/graph-timeline.ts#L57) separates close marks into rows and names the keyboard targets. [Table](../../../frontend/src/lib/graph-table.ts#L27) identifies the links actually drawn. The [headings and Other entity column](../../../frontend/src/components/graph/link-table.tsx#L76) stay visible during scrolling. A narrow screen previously cut off the name beside the inspector. | [Dense months](../../../frontend/tests/graph-timeline.test.mjs), [keyboard selection](../../../frontend/tests/graph-timeline-ui.mjs), [all 106 links](../../../frontend/tests/graph-table-ui.mjs) and [horizontal scrolling](../../../frontend/tests/graph-table-ui.mjs#L77) |
| Rapid keyboard switches could leave focus in the old view. On a narrow laptop, Arrow keys could scroll the active Table row under a heading. | The [view switcher](../../../frontend/src/components/graph/view-switcher.tsx#L143) registers shortcuts before paint. Table reserves room for the fixed column and headings. | [History, selection and focus](../../../frontend/tests/graph-table-ui.mjs#L135). A separate probe checked 225 key presses and 12 scroll endpoints. |
| Different relationships between the same entities gave two paths the same label. | [Route labels](../../../frontend/src/lib/graph-paths.ts#L36) name the links that differ, in each link's own direction. The [Paths view](../../../frontend/src/components/graph/path-view.tsx#L463) wraps long words in the inspector. | [Route names](../../../frontend/tests/graph-paths.test.mjs). A separate probe checked unbroken names at widths of 390, 1,024 and 1,440 px. |
| A path could show a blank quote without a source link. A failed load had no retry. | [Paths](../../../frontend/src/lib/graph-paths.ts#L55) skips blank quotes and prefers stated records. [Open source](../../../frontend/src/components/graph/path-view.tsx#L297) links to the chosen document and marks inferences. [Retry](../../../frontend/src/components/graph/path-view.tsx#L443) retains both endpoints. | [Route direction and quote selection](../../../frontend/tests/graph-paths.test.mjs) and [path retry](../../../frontend/tests/graph-path-ui.mjs) |
| An archive search can find an entity outside the map. A dense map can omit thousands of links. | [Overview](../../../frontend/src/components/graph/overview-view.tsx#L616) locates visible names and opens Focus for off-map names. It separates loaded, drawn and omitted counts. [Omitted links](../../../frontend/src/components/graph/overview-relationships.tsx#L230) appear in groups of 100. | [Following a name](../../../frontend/tests/graph-overview-follow-ui.mjs) and [map density](../../../frontend/tests/graph-overview-density-ui.mjs) |
| Redrawing thousands of document mentions slowed panning and zooming. | The [canvas](../../../frontend/src/components/graph/overview-canvas.tsx#L379) reuses a [bounded image](../../../frontend/src/components/graph/overview-canvas.tsx#L37) of the dense background during motion. Picking still uses the original geometry. The canvas restores vector strokes when motion stops. | [Document mentions](../../../frontend/tests/graph-overview-mentions-ui.mjs) and [paint and picking checks](../../../frontend/tests/overview-gate.mjs) |

A separate browser check used the built frontend and the local graph API with Neo4j. One exact name opened ahead of 24 partial names. Two exact names kept the choices open. Searches for W-2 and 青空商店 opened their own entities.

Two stored employment links produced one directed row with three documents. The same two endpoints exposed three distinct direct paths. The browser showed the direction and type of each link at widths of 390 and 1,440 px. A stub made the second document unavailable. The inspector showed the first quote and omitted the second document's title and quote. The row still counted that source.

At both widths, I also opened **Preview archive map** and searched for the first entity. The map showed two pairs among three linked entities. The selected pair listed the three directed relationships once each. **Show evidence** opened the employment quotes. The same unavailable source appeared as **Untitled document**. The [visibility check](../../../app/main.py#L1639) removes the quote and rationale. The [existing display contract](../../../frontend/tests/graph-overview-mentions-ui.mjs#L293) retains the card. The reader cannot distinguish a withheld title from a missing title on that card. These checks cover display behavior. They do not establish access control across the application.

I also enumerated simple paths independently on a seven-entity graph. The graph included parallel links, reversed directions, an inference conflict, evidence links and a self-link. I compared all 42 ordered endpoint pairs at depths two through four. Each pair ran with inferred links on and off, and with and without an excluded intermediate entity where applicable. All 504 searches agreed on order, link identity, endpoints, weight and support. The comparisons covered 1,064 returned paths.

One stress case put 1,000 two-step routes with inferred support ahead of a three-step route with stated support. Checking support only after traversal used all 1,000 candidate slots. The intermediate build returned nothing with **Inferred links** off. The [traversal filter](../../../app/graph.py#L1655) now excludes scalar inferences and recognizes the matching, sorted records that ingestion writes. The revised search returned the three-step route. A [smaller regression](../../../tests/test_graph_relationships.py#L275) covers single-source and multi-source links.

A separate check compared the early filter with decoded support in 2,972 cases. I varied document IDs, flag combinations, JSON spacing, quotes and record order. The filter excluded no stated or mixed link in those cases. It identified all six inferred-only cases produced directly by the current serializer. Ambiguous cases went to the final check.

The [1,000-candidate cap](../../../tests/test_graph_paths.py#L199) and [five-second timeout](../../../tests/test_graph_paths.py#L205) still apply. Parallel copies and older record formats can use candidate slots before the final support check. With matches, **Best of the paths checked** signals an incomplete search. Without matches, the [status](../../../frontend/src/components/graph/path-view.tsx#L449) says the search stopped early. The [browser check](../../../frontend/tests/graph-path-ui.mjs#L124) distinguishes an incomplete search from a completed search with no path.

### Exploring the graph

Focus opens first. A symbol identifies the kind of entity. An arc groups related links. A dashed line marks inferred support. Selecting a relationship brings up the individual sources. The [view controls](../../../frontend/src/lib/graph-url-state.ts#L16) use these shortcuts outside text fields.

| Question | View | How to start |
| --- | --- | --- |
| Which people, places or records connect to one name? | Focus | Press `1`. Select a count to inspect the hidden links in that family. |
| Where do two branches meet? | Explore | Press `2`. Expand a neighbor. The trail lets you collapse a branch and return to the starting point. |
| When did the documents mention these links? | Timeline | Press `3`. Select a mark for its source. Undated records stay separate. |
| Which links did the drawing leave out? | Table | Press `4`. Sort the rows or use the arrow keys. The **On canvas** column identifies the visible links. |
| How do two names connect? | Paths | Press `5`. Choose the endpoints. Compare the relationship directions and each route’s weakest link. |
| Which groups make up the archive? | Overview | Select **Preview archive map**. Search for an entity or select a group. **Open in Focus** returns to one entity. |

On a phone, **Links** lists the relationships. **Evidence** lists the documents. **Graph** opens the drawing. The [phone checks](../../../frontend/tests/graph-phone-tabs-ui.mjs) cover these tabs and navigation history.

## Other workflows

| Trigger and consequence | Change | Check |
| --- | --- | --- |
| An older task poll finishes after a newer one. A completed job can appear to resume. A failed graph search can lose the query. | [Status](../../../frontend/src/app/page.tsx#L252) ignores superseded replies, suspends polling in hidden tabs and [keeps a failed query](../../../frontend/src/app/page.tsx#L330) on the page. | [Out-of-order polls and search errors](../../../frontend/tests/dashboard-status-ui.mjs#L427) |
| A search, row expansion or reindex finishes after the reader changes the document selection. Results can appear under the wrong state. | [Documents](../../../frontend/src/app/documents/page.tsx#L150) cancels outdated reads, checks [row identity](../../../frontend/src/app/documents/page.tsx#L201) and prevents competing reindex requests. [Document details](../../../frontend/src/app/documents/%5BdocId%5D/page.tsx#L46) keep notes and pending writes with the document. A failed refresh warns that the displayed copy may be stale. | [List and bulk actions](../../../frontend/tests/documents-ui.mjs#L180) and [detail refresh](../../../frontend/tests/document-detail-ui.mjs#L150) |
| Candidate and merge history reads can finish in reverse order. A stale response can bring back an old action. | [Entities](../../../frontend/src/app/entities/review/page.tsx#L136) keeps only the latest response for each list. Leaving the page stops the wait for background work. | [Merge confirmation, failure, lock and undo](../../../frontend/tests/entity-review-ui.mjs) |
| Two documents finish out of order. Progress reported the other document's title. Field and chunk counts could appear as entity and relationship totals. | [Progress](../../../app/main.py#L126) associates each result with its own title. [Ingestion](../../../app/pipeline.py#L250) counts distinct indexed entities, including record nodes, and relationships with support. A document with no named entity still logs a warning. | [Titles, counts, warnings and cancellation](../../../tests/test_ingestion.py#L1207) |
| A large import created one waiting task per document. Shutdown could leave writes in progress. | A [bounded pool](../../../app/pipeline.py#L884) consumes the input in order and saves each result in its original slot. Cancellation blocks new processing and waits for admitted writers to finish. | [Writer drain](../../../tests/test_ingestion.py#L1280) and [10,000 results in order](measure-backend.py) |
| A slow log reader fell behind. A worker thread could fail to wake the reader. The error filter omitted critical messages. | The [log handler](../../../app/main.py#L40) schedules wakeups on the reader's loop. Each [stream](../../../app/main.py#L1819) retains the newest 500 messages. A slower reader can still lose older messages. | [Slow reader, worker thread and CRITICAL](../../../tests/test_log_stream.py#L13) |
| Live messages can arrive before log history. Overlap could double-count the boundary. Repeated legitimate messages must remain visible. | [Logs](../../../frontend/src/app/debug/page.tsx#L37) removes only the shared suffix and prefix, limits queued rows between frames and reuses unchanged rows. Equality uses timestamp, level, logger and message. The stream has no unique server event ID. | [Burst, reconnect, history overlap and repeats](../../../frontend/tests/logs-ui.mjs) |

Ask keeps eight answer states, including Interrupted. The [component gallery](../../../frontend/src/app/gallery/page.tsx) now shows all eight. Firefox previously expanded a 390 px layout to 569 px. Keeping visually hidden labels inside their own scroll areas restored the 390 px width. The [answer checks](../../../frontend/tests/answer-states-ui.mjs) cover the visible state. The [completion checks](../../../frontend/tests/completion-ui.mjs) cover evidence, restored answers and dates. Two [restart checks](../../../frontend/tests/ask-restore-real-ui.mjs) used the local API and PostgreSQL. Refreshing or opening another reader followed one answer. Killing the API left the interrupted attempt visible, and Retry started one new attempt. The unavailable model list and disconnected stream were expected in this test.

### Entity matching and cache checks

The [entity resolution check](../../../scripts/measure_entity_resolution.py#L209) seeded 5,000 people and ten documents with 24 mentions each. It included ten split decisions and ten revoked aliases. The two versions produced byte-identical decisions for all 240 mentions. Each created 100 nodes. Both averaged 72 Neo4j queries, 7,352.9 iterated rows and 309.7 PostgreSQL statements per document. The base run took 1,192.1 ms per document at the median. The revised run took 1,240.7 ms. One run per version cannot distinguish a change from normal timing variation. The script used fixed embedding vectors.

The [Redis check](../../../scripts/measure_redis_cache.py) repeated each operation 2,000 times per version. Cache hits, misses, writes and evictions each used two round trips. Clearing the cache and reading the corpus generation each used one. The counts did not change. The client warned that [setex](../../../app/cache.py#L123) is deprecated. Both runs completed without a command error.

## Measured cost

### Isolated functions

The [recorded measurements](measurements.json) include the three values behind each function result and every timed database request. Each number in the next table is the median of three run medians on one logical CPU of an Intel Core Ultra 9 285HX. I alternated the order of the two checkouts. Both used Node 24.22.3 and Python 3.12.14. The harnesses construct inputs before timing and run three warmups. A lower time means the operation finished sooner on this fixture.

| Operation | Samples per run | Base (ms) | Revised (ms) |
| --- | ---: | ---: | ---: |
| Rank 2,000 links by family | 21 | 12.899 | 1.559 |
| Place neighbors for 2,000 links | 21 | 10.265 | 1.840 |
| Reveal 25 filtered neighbors behind 120 hidden ones | 11 | 115.864 | 5.132 |
| Place 150 labels among 150 obstacles | 51 | 0.759 | 0.332 |
| Position marks in 1,000 distinct months | 21 | 9.019 | 0.483 |
| Assemble the first 500 of 6,000 relationships | 9 | 86.715 | 55.672 |
| Assemble 500 relationships after row 5,000 | 9 | 89.131 | 55.318 |
| Schedule 10,000 documents with four workers | 9 | 152.167 | 17.887 |
| Merge repeated results for 150 passages | 21 | 1.026 | 0.226 |
| Rerank 150 passages | 9 | 78.353 | 26.069 |
| Rank 150 full-text passages | 9 | 75.794 | 66.704 |
| Join four simulated 10 ms searches | 11 | 40.926 | 10.451 |

Python's `tracemalloc` ran separately from the timing samples. Each relationship had three source records. The table excludes fixture construction, database work, network traffic, storage and model calls. The peak is memory allocated by Python during the operation. It does not measure the whole server process.

| Operation | Base peak (KiB) | Revised peak (KiB) |
| --- | ---: | ---: |
| First relationship page | 10,001 | 1,704 |
| Page after row 5,000 | 10,002 | 1,725 |
| Schedule 10,000 documents | 14,579 | 1,961 |

The [relationship reader](../../../app/graph.py#L1120) still reads and merges every directed key on each request. It now updates the version digest incrementally and builds response records only for the requested page. Both the total count and the change detector still cover rows outside the page. The worker test checks scheduling overhead with a yielding stub. It cannot predict the duration of real ingestion.

### Overview with Neo4j

I ran two local API processes against the same [synthetic graph](../../../tests/test_graph_overview.py). Each response described 6,250 entities and 3,125 pairs. The test timed the in-process HTTP request, including the database read and response encoding. After two warmups per version, I alternated request order across 14 pairs.

The median request took 418.565 ms before and 263.085 ms after the change. The revised request finished sooner in 13 of 14 pairs. The median reduction within each pair was 179.815 ms. The graph snapshot stayed unchanged. All responses contained 711,619 bytes with the same SHA-256 digest, `7428f7964454ea71b2d0ec20bb9423ffacb3792c6c19c1bfa10af39c46af43af`.

An intermediate version counted distinct links but still read each entity as a separate result. In that comparison the median rose from 319.380 ms to 442.875 ms. I tested both ways of reading the nodes against the same data. The median fell from 198.265 ms to 80.770 ms across eight measured reads after two warmups. Grouping the links gave no comparable gain. The [revised query](../../../app/graph.py#L1058) collects up to 8,001 short rows in one result and still streams the links.

The extra row indicates whether Overview had to omit any entities. The [cutoff test](../../../tests/test_graph_overview.py#L199) gives a late ID two links. The entity displaces an earlier ID with one link. Overview returns the 8,000 selected entities in ID order. It counts entities linked only to documents separately, whether the relationship is a mention or an ordinary link. The [size and stability test](../../../tests/test_graph_overview.py#L173) also checks shortened names, owner lookup and the graph before and after the read.

A new source for an existing link can change support without changing the map version. The [layout cache](../../../frontend/src/components/graph/overview-view.tsx#L52) keys on the response object. A fresh response triggers a new layout even with the same map version. The [separate relationship version](../../../frontend/src/components/graph/overview-relationships.tsx#L64) can restart pagination when support changes.

First requests varied with load and query compilation. The intermediate comparison started at 361.28 ms and 805.43 ms respectively. The final comparison started at 648.41 ms and 430.16 ms. These runs do not establish a cold-start improvement.

### Paths with Neo4j

The [busy hub](../../../tests/test_graph_paths.py#L187) has 660 links. The endpoints connect through 659 different four-step routes. I requested the top five. For comparison I also used three two-step routes with mixed evidence. Both tests requested paths up to four steps long.

Each version ran in its own local API process against the same database. I alternated the order across 14 measured pairs after two warmups. The comparison included the full in-process request. In each example the response content agreed across all requests, including route order, weights, counts and evidence labels.

| Example | Base median (ms) | Revised median (ms) | Faster revised requests |
| --- | ---: | ---: | ---: |
| Four steps through the 660-link hub | 1,463.589 | 135.502 | 14 of 14 |
| Three short routes | 40.188 | 43.698 | 2 of 14 |

The small example took about 3.5 ms longer at the median. The new query collects the support for each distinct link before cutting the results to five.

In an isolated Neo4j `PROFILE` comparison, one four-step expansion produced 434,281 rows and 1,312,736 database hits. Expanding two steps from each end produced 659 rows and 663 database hits on each side. The join retained the same 659 routes. These numbers describe the expansion operators. They exclude endpoint lookup, response assembly and the remaining query operators.

### Browser observations

Chromium 159.0.8154.6 used software rendering with SwiftShader at 1440 × 900 and a device scale factor of one. These are observations from individual runs. The browser counts canvas redraws over time. It does not measure the display refresh rate.

| Fixture | Pan redraws/s | Zoom redraws/s | Painted samples | Selected lines |
| --- | ---: | ---: | ---: | ---: |
| 3,000 relationships and 12,000 mentions before gesture caching | 22.1 | 13.9 | 16 of 16 | 3 |
| Same data after gesture caching | 50.3 | 37.6 | 16 of 16 | 3 |
| Same data in the final browser suite | 57.5 | 41.8 | 16 of 16 | 3 |
| 15,000 relationships in the final browser suite | 35.4 | 43.9 | 16 of 16 | 2 |

A separate probe selected the same five lines before and after panning, zooming and choosing **Fit view**. The [timer](../../../frontend/tests/overview-gate.mjs#L64) starts at navigation and ends at the first fitted frame after **Show every match**. The mentions run took 1,977 ms and loaded 2,540,044 bytes in 17 pages. The relationship run took 5,179 ms and loaded 5,171,065 bytes in 17 pages. Both fixtures restored all 15,000 distinct segments after **Fit view**. The runs used software rendering, so the hardware graphics performance threshold did not apply.

For Logs, a local browser probe sent 1,500 synthetic messages to a stubbed event stream. It then appended one message at a time for 16 frames. The median time from delivery to a document mutation fell from 129.15 ms to 15.80 ms. The initial batch took 173.3 ms and 51.2 ms respectively. These measurements stop at the browser's mutation observer and exclude network latency and screen presentation.

## Verification

I used the [repository checks](../../agents/validation.md). Both checkouts used the same application dependencies. The backend ran on Python 3.12.14. The browser container used Node 24.22.3, Python 3.12.3 and the [pinned Playwright 1.65.1 image](../../../frontend/tests/visual-policy.mjs#L3).

| Check | Result |
| --- | --- |
| Python suite with Neo4j 5.26.31, PostgreSQL 16.15 with pgvector and Redis 7.4.11 | All 1,301 tests passed. |
| Python suite without services | 1,126 passed. The runner skipped 175 database checks. The run above included those checks. |
| Frontend | Lint and type checks passed. All 174 unit tests passed. The production build generated ten static pages. |
| [Chromium runner](../../../frontend/tests/run-browser-checks.mjs#L91) | 39 interaction suites passed. Both local API recovery tests passed separately. |
| [Chromium captures](../../../frontend/tests/visual.spec.mjs#L399) | 352 applicable states passed across both themes at 1,440 × 900 and 390 × 844. The runner skipped 16 phone-only cases on desktop. |
| Additional WebKit and Firefox layout checks | Each engine passed 84 desktop dark and 92 phone light states. Each skipped eight phone-only cases on desktop. These probes checked width, content, readiness and page errors. |
| [Design guide](../../../DESIGN.md) and assets | The checks matched 90 theme colors and 15 type roles. All five PNGs matched fresh renders of the [archive mark](../../../frontend/public/archive.svg). Both embedded favicon images matched their PNGs. The complete [web manifest](../../../frontend/public/site.webmanifest) matched its intended fields. |
| Dependencies and source checks | The production npm audit reported zero known vulnerabilities. All 67 installed Python packages had compatible requirements. A syntax check parsed 60 Python files under `app` and `scripts`. The patch passed `git diff --check`. |

I compared two local capture runs of the revised application. All 72 main images matched byte for byte. Among the 280 additional states, ten component gallery images differed. The automatic scroll position varied behind the open controls. I [centered the relevant section](../../../frontend/tests/visual.spec.mjs#L405) before the test opened each control. I repeated all 18 applicable overlay states four times. Each state produced four identical images. All 72 checks passed. The runner skipped eight phone-only cases on desktop. I also repeated the keyboard probes for the 14 affected dialog states.

The [manual Container Images run](https://github.com/bmccarn/paperless-knowledge-graph/actions/runs/49196455263) generated the 72 [reference screenshots](../../../frontend/tests/baselines) under the [capture policy](../../agents/validation.md#L77). All 352 captures matched the reviewed images byte for byte, including the 18 repeated overlay states. The accessibility report identified the same targets for manual review and found no violations.

### Keyboard and contrast

The [automated checks](../../../frontend/tests/visual.spec.mjs#L451) reported no axe violations and no visible text below 12 px. The [exception list](../../../frontend/tests/accessibility-exceptions.json) was empty. Axe also flagged 114 states for manual inspection. A state can contain both kinds of uncertainty.

- **Hidden controls.** In 76 states I followed Tab and Shift+Tab until focus repeated. All 1,114 moves landed inside a dialog, alert dialog, menu or listbox. None entered a hidden or inert container.
- **Contrast.** In 72 states I checked 262 targets. I compared black and white renders to locate the visible letters. I then hid the letters to measure the background beneath them. For 208 targets, every sampled background met a 4.5 to 1 ratio against the text color. The lowest sample was 5.63 to 1. The remaining 54 targets were covered or clipped. I could not measure those letters in that state.

These checks do not certify accessibility. I did not test a physical phone, a screen reader, Safari or hardware graphics performance.

### Browser differences

The additional browser checks used the project's synthetic data. I kept the repository's Chromium checks intact. The following limitations apply to the diagnostic runs.

- **WebKit.** Forced navigation during a fetch produced an access-control message in Playwright. A minimal same-origin page reproduced the message on cancellation, without an in-page error. A control page with a deliberate error reported it. The affected checks passed after outstanding requests settled. The final Paths check passed with this wait before navigation.
- **Firefox.** Some Playwright 1.65.1 bulk reads of controls named by `aria-labelledby` crashed the Firefox 159 test page. Reading the same elements individually worked. A separate Firefox 162 run passed the previously affected bulk reads. One fixed-node drag comparison still crossed a rounding boundary. The measured change before rounding was 0.000031 graph units. A separate probe using a 0.0001-unit tolerance passed. The original exact comparison did not pass in that Firefox run. The final Paths check passed in the pinned Firefox build.
- **Test server.** Closing a large JSON response while Node paused its parser triggered an assertion. The [fixture](../../../frontend/tests/accuracy_fixture.py#L933) now uses HTTP/1.1 with [length-delimited JSON](../../../frontend/tests/accuracy_fixture.py#L953). The [log](../../../frontend/tests/accuracy_fixture.py#L971) and [answer](../../../frontend/tests/accuracy_fixture.py#L1315) streams still close to signal completion. Production HTTP handling did not change.

<details>
<summary>Dependency source checks</summary>

Playwright 1.65.1 uses the same bulk evaluation path for these reads in `playwright-core/lib/coreBundle.js:60314,60508–60514`. I also checked [accessible name resolution](https://github.com/microsoft/playwright/blob/v1.65.1/packages/injected/src/roleUtils.ts#L507-L515). I found no change to this behavior through stable 1.66.0. The related edits were `ccd600d`, `ff7cf8e`, `1dc2d6d`, `3eb8346` and `ae56e26`. Version 1.66.0 first bundles Firefox 162 in a stable Playwright release.

The [WebKit error reporter](https://github.com/microsoft/playwright/blob/v1.65.1/packages/playwright-core/src/server/webkit/wkPage.ts#L542-L563) corresponds to `playwright-core/lib/coreBundle.js:51699–51718` in 1.65.1. The intervening edits were `e1c19a6`, `84c4929`, `e5896d2` and `0462c49`. I found no change to that reporting path through 1.66.0.

In Node 24.22.3, bundled Undici 7.30.2 calls `parser.finish()` on socket end at `internal/deps/undici/undici:7888`. The method asserts that the parser has resumed at line 7449. The first 7.x release with the paused-parser fixes was 7.30.4 (`b668eb3a`, `d4d5eafb`). The later 7.30.5 change (`b8a3c763`) affects RISC-V. The 8.x changes were `13f6af6d` in 8.3.0, `d03fb244` in 8.4.1 and `7d78f7dd` in 8.6.0. The latest release I checked was 8.14.1. The application still uses its original lockfiles.

</details>

## Reproducing the measurements

Install the locked dependencies as described in [Validation](../../agents/validation.md). Use the same scripts from the revised checkout for both revisions. Run the following commands from each checkout root. Choose an available logical CPU in place of 6 on smaller systems. The affinity command below is for Linux.

```bash
d=/path/to/revised/docs/audits/2026-12-13-graph
export KG_ENV_FILE=
npm --prefix frontend test
taskset -c 6 node "$d/measure-graph.cjs"
PYTHONPATH="$PWD" taskset -c 6 python "$d/measure-backend.py"
PYTHONPATH="$PWD" python "$d/check-ranking.py"
```

The [graph](measure-graph.cjs) and [backend](measure-backend.py) scripts print the median per operation. I ran each three times in base/revised, revised/base and base/revised order. The [ranking script](check-ranking.py) prints each result and document position. The [measurement file](measurements.json) stores the function timings, memory readings and database request timings.

The database tests create and delete synthetic records. Use empty disposable local services and the [test variables](../../../.github/workflows/container-images.yml#L83). Run the tests serially. The offline run omits those variables.

```bash
python -m unittest discover -s tests -t . -v
npm --prefix frontend run lint
npm --prefix frontend run typecheck
npm --prefix frontend run build
npm --prefix frontend run test:browser
```

To repeat the paired requests, use the setup and teardown in [Neo4jOverviewTests](../../../tests/test_graph_overview.py#L116) and [Neo4jPathTests](../../../tests/test_graph_paths.py#L56). Run one class at a time. Use one API process per revision and the same database for both. Run 16 requests per revision for each row. Start each even-numbered pair with the base process, counting from zero. Start each odd-numbered pair with the revised process. Discard the first two pairs before taking medians.

| Key in the measurement file | Fixture and in-process request |
| --- | --- |
| `overview` | [Overview fixture](../../../tests/test_graph_overview.py#L117), `GET /graph/overview` without an owner name |
| `hub` | [Paths helper](../../../tests/test_graph_paths.py#L28) with `a=P+'hub-a'`, `b=P+'hub-b'`, `max_len=4` |
| `example` | Same helper with `a=P+'a'`, `b=P+'b'`, `max_len=4` |

For Overview I hashed the response bytes. For Paths I hashed the parsed data after Python’s `json.dumps(data, sort_keys=True)` and UTF-8 encoding. Sorting object keys preserves the route order. The browser and database results above describe local synthetic workloads. The checks did not measure a production archive, model latency or live answer accuracy.
