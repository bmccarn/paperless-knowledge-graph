# Storage integrity and retrieval decisions

This supplements the [implementation specification](accuracy-and-reliability.md). The chosen design keeps exact vector retrieval, preserves source support per document, and treats completion hashes as recovery markers across datastores.

## Relationship support

A single `source_doc` property cannot represent two documents supporting the same edge. Storing duplicate edges per document would complicate graph identity and browsing. The implementation keeps one endpoint/type edge with `source_doc_ids` and JSON `support_records`, one record per source document. Each record preserves original confidence, inferred status, quotes and rationale. Re-ingesting the same source replaces its record without inflating weight. Canonical entity merges union same-source quotes and retain conservative inferred/confidence summaries.

Creation, deletion and canonical merging use Neo4j write transactions. Document deletion removes only that document's support; another source keeps the edge alive. Orphan cleanup considers only affected nodes, preserving unrelated entities being prepared by another document worker. Legacy scalar support is read conservatively; evidence already overwritten by older versions cannot be reconstructed without reindexing the source documents.

Review decisions store identity snapshots in PostgreSQL JSONB. Sorting UUID pairs also sorts their snapshots. Source-grounded names and document associations carry vetoes through supported canonical merges and reindexing, while ambiguous identity remains blocked for review.

## Vectors

The configured embeddings have 3,072 dimensions. pgvector's ordinary vector HNSW index supports 2,000 dimensions, while halfvec supports 4,000. The [upstream reference](https://github.com/pgvector/pgvector#hnsw) documents those limits and [half-precision indexing](https://github.com/pgvector/pgvector#half-precision-indexing).

`vector_search()` orders by exact distance over the original vectors. Filtered, document-scoped and entity searches are exact too; there are no approximate vector indexes.

Startup now refuses incompatible vector dimensions without dropping tables, hashes or source data. An operator must prepare an explicit migration; a regression preserves existing data when the mismatch is detected.

## Keyword search

`keyword_search()` returns chunks whose pg_trgm similarity to the question is at least `KEYWORD_SIMILARITY_THRESHOLD` (0.1), then adds exact substring matches. Similarity is the number of shared trigrams divided by the number in either text. It cannot exceed question trigrams divided by chunk trigrams, so a chunk with more than ten times the question's distinct trigrams cannot match. The index `idx_content_trgm_count` on `cardinality(show_trgm(content))` skips those chunks without reading their text. The similarity test itself is unchanged, so the filter affects speed only. Chunks with equal similarity are ordered by document ID and chunk index. When a tie crosses the result limit, the chunks with the lowest document IDs are kept. Earlier versions left that choice to PostgreSQL, so it could change after a document was stored again with the same text, or between two parallel scans of unchanged data. The new choice is permanent. A search can therefore return different tied chunks than an earlier version did, and removing exact matches from the list can then change its length.

The gain shrinks as the question grows. A question with more than about a tenth of a typical chunk's distinct trigrams (100 to 140, or roughly 130 to 180 characters) reads every chunk. An archive made only of very short chunks gets slower: with 60,000 chunks of about 47 characters, the median search went from 176 ms to 286 ms. The GIN index `idx_content_trgm` still serves the exact substring search.

The planner estimates the cost of reading trigrams far too low and can choose a table scan, so the trigram query runs with `SET LOCAL enable_seqscan = off` in its own transaction. The exact substring query runs outside it.

### Building the keyword index

The first start after an upgrade builds the index inside the startup schema transaction. That transaction holds an exclusive lock on `document_embeddings` for the whole build, so reads and writes of the table wait. An interrupted build rolls back completely and the next start repeats it. If the platform stops a container that takes too long to start, a build longer than that limit restarts forever.

Build times for 60,000 chunks of 4,000 characters on a development machine, and the chunk count at which the slowest run, scaled linearly, passes 300 seconds:

| PostgreSQL | Parallel workers | Build time | 300 seconds at |
| --- | --- | --- | --- |
| 18 | yes | 12 to 14 s | 1.3 million chunks |
| 18 | no | 35 s | 510,000 chunks |
| 16 | yes | 11 to 22 s | 840,000 chunks |
| 16 | no | 21 s | 860,000 chunks |

Slower processors lower these counts in proportion. A synchronous streaming standby did not lengthen the build, but reads of the table on the standby wait as well.

For a large archive, slow hardware or a short startup limit, build the index by hand before the upgrade, while the earlier version keeps running:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_content_trgm_count
ON document_embeddings (cardinality(show_trgm(content)));
```

Run it once, outside a transaction. Two of these builds at the same time can deadlock. Then check the result:

```sql
SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('idx_content_trgm_count');
```

- `t`: the index is ready. Upgrade; startup does not build it again.
- `f`: the build was interrupted. Neither startup nor `IF NOT EXISTS` repairs it. Run `DROP INDEX CONCURRENTLY idx_content_trgm_count;`, then build it again.
- No row: the index does not exist.

Without a valid index, search returns the same rows at about the earlier version's speed. Earlier versions ignore the index, so a rollback does not need to remove it.

Trigram counts depend on the PostgreSQL and system locale versions for some non-ASCII letters, and a stale count can hide a match. After upgrading PostgreSQL or the system locale library, run `REINDEX TABLE CONCURRENTLY document_embeddings;`.

## Recovery and query snapshots

Document text, extraction coverage and document vectors are prepared before replacement. A completion hash is written last. Failed replacement leaves a missing marker for reconciliation, and active/failed replacement invalidates query caches. A query whose corpus generation changes or whose evidence documents lack completion markers returns an indexing/retry disposition instead of publishing an answer from that snapshot.

Graph mutations initiated by HTTP routes reserve the same process-local admission slot used by ingestion. A cancelling task retains ownership until its writes drain. Manual merge/delete cannot overlap that task in the supported single-process deployment. These mechanisms do not provide distributed admission or an atomic transaction spanning PostgreSQL, Neo4j and Redis.

## Validation

`tests/test_storage_integrity.py` uses actual Neo4j/PostgreSQL for shared support, deletion in either order, idempotence, scoped orphans, review snapshots, prepared vectors and dimension mismatch. `tests/test_redis_storage.py` verifies shared corpus generation against actual Redis. Other tests cover Redis outages, bounded memory, copies, event-loop progress and partial ingestion failures with controlled adapters.
