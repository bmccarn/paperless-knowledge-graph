# Entity candidate lookup

Issue [#275](https://github.com/bmccarn/paperless-knowledge-graph/issues/275). Measured at `fc4b091`, part of [#71](https://github.com/bmccarn/paperless-knowledge-graph/issues/71).

## Result

`EntityResolver.resolve` read every node of the label for each mention and ran its veto checks on every one of them. On a label with 5,000 Person nodes, a document of 24 mentions took about 26 s. Two changes cut that to about 1.3 s with identical results:

1. The veto checks in `_match` run only for a node that already has a reason to match, and `alias_revocations` skips nodes that have no revoked alias. Both reorderings return the same values. Caching `name_key` was tried and gave no gain once the read was narrowed: 1.2 to 1.3 s without the cache against 1.3 to 1.4 s with it.
2. `GraphStore.get_entity_candidates` reads only the nodes that can change the result. The resolver passes one word for each name key a match can have. The query leaves out a node only when its name is plain ASCII, none of the words appears in its name or alias records, it has no revoked alias, and it is not the isolated node for this source.

The number of queries per document did not change. The number of rows iterated fell by 94%.

## Method

`scripts/measure_entity_resolution.py` seeds the Person nodes in a disposable local Neo4j, calls the real `resolve` for each mention, and counts every Neo4j `run`, every Neo4j row it iterates and every PostgreSQL `fetch`, `fetchrow`, `fetchval` and `execute`. It does not count `BEGIN` or `COMMIT`, or a row taken with `single()`. It reads the result of each mention after the timer and the counters stop. It refuses non-local hosts. It writes under a random uuid prefix and a random PostgreSQL schema, and removes only those on exit. It also writes the result of each mention, so two runs can be compared byte for byte.

```
python3 -m scripts.measure_entity_resolution --neo4j-bolt bolt://127.0.0.1:7687 \
    --postgres-dsn postgresql://postgres@127.0.0.1:5432/kg_test --documents 3 --special 10 --outcomes after.json
```

Setup: `neo4j:5-community` and `pgvector/pgvector:pg16` in Docker on loopback, Python 3.13.15, neo4j driver 6.4.1. The Python version differs from the 3.12 image. Three documents per run, two runs per row. Each mention is a name from a fixed list, so every run uses the same inputs.

The fixture has 5,000 Person nodes. With `--special 10`, 60 of them are review fixtures: ten nodes with a verified alias, ten with a revoked alias, ten pairs of identical names, and ten pairs with a recorded split decision. Each document then has 24 mentions: 8 existing names, 4 in "Last, First" order, 4 new names, 2 verified aliases, 2 revoked aliases, 2 ambiguous names and 2 split names. With `--special 0` the fixture has no review rows, and each document has the first 16 mentions.

## Before and after

Per document, mean of three documents.

| Fixture | Run | Wall time before | Wall time after | Neo4j queries | Neo4j rows iterated before | Neo4j rows iterated after | PostgreSQL statements |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10 splits, 10 revoked aliases | 1 | 26.8 s | 1.39 s | 70 | 120,293 | 7,186 | 311.7 |
| 10 splits, 10 revoked aliases | 2 | 25.2 s | 1.30 s | 70 | 120,293 | 7,186 | 311.7 |
| No review rows | 1 | 5.70 s | 0.67 s | 32 | 80,070 | 4,800 | 47.7 |
| No review rows | 2 | 6.19 s | 0.61 s | 32 | 80,070 | 4,800 | 47.7 |

The result of every mention is identical before and after, in both fixtures and both runs.

Reordering the checks alone, with the full-label read, gave 7.2 s and 3.9 s in a single run, measured with an earlier version of the script that also timed its result lookups. A profile of that state showed the remaining time was the driver unpacking 5,000 rows for each mention. That measurement justified narrowing the read.

The query count stays at 70 and 32 because each mention still runs the same queries: one candidate read, one source binding or node creation, and the embedding checks. PostgreSQL statements are 13 per mention with ten revoked aliases and 2 to 3 without. The extra ten are `preserve_alias_revocations` writing the same ten ledger rows again on every mention. The rows are idempotent, so this costs time but changes no result. This change does not remove them.

## Why the narrowed read keeps every match

`_match_reason` accepts a node only through one of these paths, and each needs the node's name key to be in a small known set.

- Orthographic: the node key equals the incoming key.
- Source expansion: the node key equals the key of a proved expansion.
- Source proof: the node key is a name in a proof that also names the incoming key.
- Human review: the node key and the incoming key are both names of one reviewed merge.
- Verified alias: an alias record of the node has the incoming key.

`name_key` lowers case, drops spaces, periods, commas and a leading title, reorders one comma, and writes a legal form at the end in short form. A plain ASCII name whose key equals a key in the set therefore contains the longest word of that key, once spaces, periods and commas are removed. Legal forms are excluded as words, because the key may have shortened them. The query returns every name that has other characters, and every node whose name or alias records have an unexpected type. A key with no word of at least three letters reads the whole label.

The other reads that the resolver makes of the whole label stay exact. A node with a revoked, quarantined or untrusted alias record is always returned, because `resolve` turns those records into ledger rows that veto matches for other nodes. The node whose `isolated_source_key` equals the key for this source is always returned.

`test_narrowed_candidate_read_keeps_every_node_that_can_match` runs against real Neo4j. It seeds adversarial spellings of Person and Organization names, node names and alias records of other types, and compares the nodes that `_match` accepts with the nodes that the narrowed read returns. It fails when any of these is removed: the character guard, the space and punctuation removal, the revoked alias clause, the isolated clause, the JSON escape check or the alias record search. Each removal was tried and failed the test.

## Behavior that stays covered

- A review decision recorded between two resolutions changes the next resolution. The decisions are read again under the mutation lock for every call. A split recorded after an ambiguous resolution makes the next resolution isolated.
- A revoked alias, a quarantined alias and a denied source proof still block a node that has a reason to match. Removing the veto block from `_match` fails these three tests.
- The identity, ambiguity, revoked alias and negative decision tests in `tests/` pass without changes to their expectations. Their in-memory graphs gained a `get_entity_candidates` method that returns every node, which the real store may do too.

## Limits

- A name without a word of three or more letters, such as "Li Wu", still reads the whole label.
- A common word returns every node that contains it. The query is a scan of the label on the server, with no index. It returned 300 rows per mention on a synthetic fixture whose words repeat across 5,000 names.
- `_auto_merge_gate` counts nodes with the same key by reading the whole label for each pair. That path belongs to the steward and is not changed here.
- The measurement covers one label with synthetic names. Real names repeat less than the fixture's names, so rows read per mention may be lower. This was not measured.
