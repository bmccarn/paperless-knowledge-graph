"""Real storage contracts against explicitly selected disposable local services."""
import asyncio
import json
import os
import unittest
from contextlib import nullcontext
from urllib.parse import urlparse
from unittest.mock import AsyncMock, patch

import asyncpg
from neo4j import AsyncGraphDatabase

from tests.runtime import configure_test_environment
configure_test_environment()
from app.embeddings import EmbeddingsStore, INIT_SQL
from app.graph import GraphStore


def local_url(name):
    value = os.environ[name]
    if urlparse(value).hostname not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("Storage tests require a disposable localhost service")
    return value


@unittest.skipUnless(os.environ.get("STORAGE_TEST_DSN"), "Set STORAGE_TEST_DSN for disposable PostgreSQL")
class PostgresIntegrityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = EmbeddingsStore()
        self.store.pool = await asyncpg.create_pool(local_url("STORAGE_TEST_DSN"), min_size=1, max_size=2)
        async with self.store.pool.acquire() as conn:
            await conn.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public; CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            await conn.execute("CREATE SCHEMA IF NOT EXISTS storage_test")
        await self.store.pool.close()
        self.store.pool = await asyncpg.create_pool(local_url("STORAGE_TEST_DSN"), min_size=1, max_size=2,
                                                   server_settings={"search_path": "storage_test,public"})
        async with self.store.pool.acquire() as conn:
            await conn.execute(INIT_SQL)
            await conn.execute("TRUNCATE document_embeddings, entity_embeddings, entity_review_decisions, document_hashes")
            await conn.execute("ALTER TABLE document_embeddings ALTER COLUMN embedding TYPE vector(3072)")

    async def asyncTearDown(self):
        await self.store.close()

    async def test_exact_search_treats_percent_underscore_and_backslash_as_literal_text(self):
        rows = [(1, 'rate 5% due'), (2, 'rate 50 due'), (3, 'tag A_B'), (4, 'tag AXB'),
                (5, r'folder A\B'), (6, 'folder AB')]
        async with self.store.pool.acquire() as conn:
            await conn.executemany("INSERT INTO document_embeddings (document_id, content) VALUES ($1, $2)", rows)
            await conn.executemany("INSERT INTO entity_embeddings (entity_uuid, entity_name, content) VALUES ($1, $2, $2)",
                                   [(str(i), content) for i, content in rows])
        for term, expected in [('5%', 1), ('a_b', 3), (r'a\b', 5)]:
            for search, key in [(self.store.keyword_search, 'document_id'), (self.store.entity_keyword_search, 'entity_uuid')]:
                with self.subTest(term=term, key=key):
                    matches = await search(term, strict=True)
                    self.assertEqual([int(row[key]) for row in matches if row['rank_score'] == 1.0], [expected])

    async def test_keyword_search_returns_what_the_trigram_operator_matches(self):
        letters = "abcdefghijklmnopqrstuvwxyz"
        # "zq" has 3 distinct trigrams, so the first three rows sit just inside, at and just outside a similarity of 0.1.
        contents = [f"zq {letters[:25]}", f"zq {letters}", f"zq {letters}0", f"zq {letters[:25]}", "zq", "zq " + "z" * 5000,
                    "Façade ÜNÏCÖDÉ 保険 İstanbul ǅ", "façade", "x" * 300, "保険", "?!", "", "zq " + " ".join(f"{i}w{i}" for i in range(500))]
        async with self.store.pool.acquire() as conn:
            await conn.executemany("INSERT INTO document_embeddings (document_id, content) VALUES ($1, $2)",
                                   [(len(contents) - i, content) for i, content in enumerate(contents)])
            counts = await conn.fetch("SELECT content, cardinality(show_trgm(content)) AS n FROM document_embeddings ORDER BY document_id DESC LIMIT 3")
            self.assertEqual([row["n"] for row in counts], [29, 30, 31])
            # The same boundary for a question with 27 trigrams: 270 match, 271 do not. Each step spells 27 more distinct trigrams.
            words = " ".join([letters] + ["".join(letters[(step + step * i) % 26] for i in range(26)) for step in (3, 5, 7, 9, 11, 15, 17, 19, 21)])
            for doc_id, content in ((270, words), (271, words + "0")):
                await conn.execute("INSERT INTO document_embeddings (document_id, content) VALUES ($1, $2)", doc_id, content)
                self.assertEqual(await conn.fetchval("SELECT cardinality(show_trgm($1))", content), doc_id)
            for query in ("zq", "ZQ", letters, "façade 保険", "ünïcödé istanbul", "x" * 200, "ǆ", "", "??", "%", " ".join(contents)):
                await conn.execute("SET pg_trgm.similarity_threshold = 0.1")
                expected = await conn.fetch("""SELECT document_id, similarity(content, $1) AS rank_score FROM document_embeddings
                    WHERE content % $1 ORDER BY rank_score DESC, document_id, chunk_index""", query)
                with self.subTest(query=query[:40]), patch("app.embeddings._literal_substring", return_value="matches nothing"):
                    rows = await self.store.keyword_search(query, 100, strict=True)
                    self.assertEqual([(r["document_id"], r["rank_score"]) for r in rows], [tuple(r) for r in expected])
        with patch("app.embeddings._literal_substring", return_value="matches nothing"):
            self.assertEqual([r["document_id"] for r in await self.store.keyword_search("zq", 100, strict=True)], [9, 8, 10, 13, 12])  # ties by document; 11 is out

    async def test_keyword_search_reads_only_chunks_that_can_match(self):
        async with self.store.pool.acquire() as conn:
            await conn.executemany("INSERT INTO document_embeddings (document_id, content) VALUES ($1, $2)",
                                   [(i, "premium " + " ".join(f"{i}w{n}" for n in range(200))) for i in range(1, 201)] + [(999, "premium due")])
        fetch, read, settings = asyncpg.Connection.fetch, [], []
        async def recorded(conn, query, *args, **kwargs):
            settings.append(await conn.fetchval("SHOW enable_seqscan"))
            if "similarity(" in query:
                nodes = [json.loads(await conn.fetchval("EXPLAIN (ANALYZE, FORMAT JSON) " + query, *args))[0]["Plan"]]
                while nodes:
                    node = nodes.pop()
                    nodes += node.get("Plans", [])
                    if node.get("Relation Name"):
                        read.append(node["Actual Rows"] + node.get("Rows Removed by Index Recheck", 0) + node.get("Rows Removed by Filter", 0))
            return await fetch(conn, query, *args, **kwargs)
        with patch.object(asyncpg.Connection, "fetch", recorded):
            rows = await self.store.keyword_search("premium due", strict=True)
        self.assertEqual([row["document_id"] for row in rows], [999])
        self.assertEqual(read, [1])
        self.assertEqual(settings, ["off", "on"])  # the exact-text query keeps the planner's own choice

    async def test_ties_at_the_keyword_limit_keep_the_lowest_documents(self):
        # Five chunks share one similarity. Two of them also hold the exact text, so they are listed first and only once.
        contents = {7: "due premium gg", 3: "premium due hh", 9: "due premium kk", 5: "due premium xx", 8: "premium due zz"}
        async with self.store.pool.acquire() as conn:
            await conn.executemany("INSERT INTO document_embeddings (document_id, content) VALUES ($1, $2)", [*contents.items(), (50, "unrelated text")])
            self.assertEqual(await conn.fetchval("SELECT count(DISTINCT similarity(content, 'premium due')) FROM document_embeddings WHERE document_id < 50"), 1)
        async def found():
            rows = await self.store.keyword_search("premium due", 3, strict=True)
            return {r["document_id"] for r in rows if r["rank_score"] == 1.0}, [r["document_id"] for r in rows if r["rank_score"] < 1.0]
        # The limit keeps documents 3, 5 and 7 of the tie; document 3 is already an exact match.
        self.assertEqual(await found(), ({3, 8}, [5, 7]))
        for changed in (50, 5, 3):
            await self.store.pool.execute("UPDATE document_embeddings SET title = 'changed' WHERE document_id = $1", changed)
            with self.subTest(changed=changed):
                self.assertEqual(await found(), ({3, 8}, [5, 7]))

    async def test_keyword_search_without_its_index_returns_the_same_rows(self):
        async with self.store.pool.acquire() as conn:
            await conn.executemany("INSERT INTO document_embeddings (document_id, content) VALUES ($1, $2)",
                                   [(i, "premium due " + " ".join(f"{i}w{n}" for n in range(i))) for i in range(1, 60)])
        # No chunk holds the words in this order, so only trigram similarity can find one.
        expected = await self.store.keyword_search("due premium", 40, strict=True)
        self.assertGreater(len(expected), 10)
        self.assertLess(max(row["rank_score"] for row in expected), 1.0)
        await self.store.pool.execute("DROP INDEX idx_content_trgm_count")
        self.assertEqual(await self.store.keyword_search("due premium", 40, strict=True), expected)

    async def test_cancelled_keyword_search_leaves_no_setting_or_transaction(self):
        # A pool rolls back and resets a connection on release, which would hide a leak, so this one never goes back.
        conn = await asyncpg.connect(local_url("STORAGE_TEST_DSN"), server_settings={"search_path": "storage_test,public"})
        self.addAsyncCleanup(conn.close)
        class Pool:
            def acquire(self): return nullcontext(conn)
        started, fetch = asyncio.Event(), asyncpg.Connection.fetch
        async def slow(conn, query, *args, **kwargs):
            self.assertTrue(conn.is_in_transaction())
            self.assertEqual(await conn.fetchval("SHOW enable_seqscan"), "off")
            started.set()
            return await fetch(conn, "SELECT pg_sleep(30)")
        with patch.object(self.store, "pool", Pool()), patch.object(asyncpg.Connection, "fetch", slow):
            search = asyncio.create_task(self.store.keyword_search("premium due", strict=True))
            await asyncio.wait_for(started.wait(), 5)
            search.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await search
        self.assertFalse(conn.is_in_transaction())
        self.assertEqual(await conn.fetchval("SHOW enable_seqscan"), "on")

    async def test_historical_index_query_uses_raw_completed_unflagged_sources(self):
        from app.history_coverage import subject_terms, choose_documents
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM document_feedback")
            for subject, offset in [("Invoice", 1000), ("Laboratory", 2000), ("Orchid", 3000)]:
                for index in range(24):
                    doc_id = offset + index
                    year = 2022 if index == 0 else 2026
                    await conn.execute("""INSERT INTO document_embeddings
                        (document_id,chunk_index,content,title,source_kind,source_content)
                        VALUES($1,0,'derived hint',$2,'ocr',$3)""", doc_id,
                        f"{subject} record {year}", f"{subject} dated January 1, {year}.")
                    await self.store.set_doc_hash(doc_id, "synthetic-hash")
                await conn.execute("INSERT INTO document_feedback(document_id,reason) VALUES($1,'synthetic')", offset+1)
                await self.store.delete_doc_hash(offset+2)
                await conn.execute("UPDATE document_embeddings SET source_kind='generated' WHERE document_id=$1", offset+3)
                await conn.execute("UPDATE document_embeddings SET chunk_index=9999 WHERE document_id=$1", offset+4)
                await conn.execute("""INSERT INTO document_embeddings(document_id,chunk_index,content,source_content,source_kind,title)
                                    VALUES($1,20,$2,$2,'ocr','Untitled')""", offset,
                                    f"Detailed {subject} reference amount 5 mg.")
        for subject, offset in [("Invoice", 1000), ("Laboratory", 2000), ("Orchid", 3000)]:
            terms = subject_terms(f"{subject} history")
            result = await self.store.historical_document_candidates(terms)
            ids = {row["document_id"] for row in result["documents"]}
            self.assertEqual(result["candidate_count"], 20)
            self.assertIn(offset, ids)
            self.assertFalse({offset+1, offset+2, offset+3, offset+4} & ids)
            self.assertTrue(all(offset <= doc_id < offset+24 for doc_id in ids))
            chosen = choose_documents(result["documents"], f"{subject} history")
            self.assertIn(offset, [row["document_id"] for row in chosen])
            limited = await self.store.historical_document_candidates(terms, 2)
            self.assertTrue(limited["truncated"])
            self.assertEqual(limited["candidate_count"], 20)
            chunks = await self.store.get_chunks_for_documents([offset], 1, relevance_terms=["detailed"])
            self.assertEqual(chunks[0]["chunk_index"], 20)
            self.assertEqual(chunks[0]["source_content"], f"Detailed {subject} reference amount 5 mg.")
            contextual = await self.store.get_chunks_for_documents([offset], 2, relevance_terms=["detailed"], include_opening=True)
            self.assertEqual([chunk["chunk_index"] for chunk in contextual], [0, 20])
            self.assertIn("January 1, 2022", contextual[0]["source_content"])
            self.assertEqual(contextual[1]["source_content"], f"Detailed {subject} reference amount 5 mg.")
        self.assertEqual((await self.store.historical_document_candidates(["invoice.*"]))["documents"], [])

    async def test_review_snapshot_reorders_with_ids_and_roundtrips(self):
        left = {"type": "Person", "names": ["zed"], "source_doc_ids": [11]}
        right = {"type": "Person", "names": ["amy"], "source_doc_ids": [12]}
        row = await self.store.add_entity_review_decision("z", "a", "split", left_identity=left, right_identity=right)
        self.assertEqual(row["left_identity"], right)
        self.assertEqual(row["right_identity"], left)
        row = (await self.store.get_entity_review_decisions())[0]
        self.assertEqual(row["left_uuid"], "a")
        self.assertEqual(row["left_identity"]["source_doc_ids"], [12])

    async def test_legacy_veto_migration_preserves_nineteen_rows_without_trusting_aliases(self):
        async with self.store.pool.acquire() as conn:
            await conn.execute("ALTER TABLE entity_review_decisions DROP COLUMN provenance, DROP COLUMN identity_status, DROP COLUMN review_id, DROP COLUMN review_method")
            await conn.executemany("INSERT INTO entity_review_decisions (left_uuid,right_uuid,decision,note) VALUES($1,$2,'never_merge','preserve')",
                                  [(f"z-left-{i}", f"a-right-{i}") for i in range(19)])
            original = await conn.fetch("SELECT id,created_at FROM entity_review_decisions ORDER BY id")
            await conn.execute(INIT_SQL)
            await conn.execute(INIT_SQL)
        for row in await self.store.get_entity_review_decisions():
            self.assertEqual(row["provenance"], "legacy_unknown")
            self.assertEqual(row["identity_status"], "unassessed")
            self.assertIsNone(row["left_identity"])
            self.assertIsNone(row["review_id"])
            self.assertEqual(row["review_method"], "legacy_unknown")
            await self.store.hydrate_entity_review_identities(
                {"left_uuid": row["left_uuid"], "right_uuid": row["right_uuid"], "decision": row["decision"]}, "unresolved_legacy")
        rows = await self.store.get_entity_review_decisions()
        self.assertEqual(len(rows), 19)
        self.assertTrue(all(row["identity_status"] == "unresolved_legacy" for row in rows))
        async with self.store.pool.acquire() as conn:
            self.assertEqual(await conn.fetch("SELECT id,created_at FROM entity_review_decisions ORDER BY id"), original)
        reviewed = await self.store.add_entity_review_decision("human-a", "human-b", "merged",
            left_identity={"canonical_name": "Example One", "type": "Organization"},
            right_identity={"canonical_name": "Example Two", "type": "Organization"},
            provenance="human_review", identity_status="active", review_id="synthetic-review-1", review_method="entity_review_api")
        self.assertEqual(reviewed["review_id"], "synthetic-review-1")
        self.assertEqual(reviewed["review_method"], "entity_review_api")
        self.assertEqual(reviewed["provenance"], "human_review")
        self.assertEqual(reviewed["identity_status"], "active")

    async def test_human_decision_provenance_requires_explicit_method_and_correlation(self):
        for method, review_id in (("legacy_unknown", "review-1"), ("auto_dedup", "review-1"), ("entity_review_api", None)):
            with self.subTest(method=method, review_id=review_id):
                with self.assertRaisesRegex(ValueError, "explicit review origin"):
                    await self.store.add_entity_review_decision("a", "b", "merged", provenance="human_review",
                        identity_status="active", review_method=method, review_id=review_id)
        self.assertEqual(await self.store.get_entity_review_decisions(), [])

    async def test_ocr_origin_and_ingestion_fingerprint_survive_storage_reads(self):
        from app.evidence import build_evidence_pack
        vector = [1.0] + [0.0] * 3071
        await self.store.store_document_embedding(101, "Date: 2099-01-01\n\nPremium $321.",
            embedding=vector, source_kind="ocr", source_content="Premium $321.")
        await self.store.store_document_embedding(101, "Invented premium $999.", chunk_index=9999,
            embedding=vector, source_kind="generated")
        await self.store.set_doc_hash(101, "original-ocr-hash", ingestion_fingerprint="metadata-fingerprint")
        self.assertEqual(await self.store.get_doc_hash(101), "original-ocr-hash")
        self.assertEqual(await self.store.get_ingestion_fingerprints([101]), {101: "metadata-fingerprint"})
        self.store.generate_embedding = AsyncMock(return_value=vector)
        for rows in (await self.store.get_chunks_for_documents([101]),
                     await self.store.vector_search("premium"),
                     await self.store.keyword_search("premium")):
            pack = build_evidence_pack("premium", {}, rows, [])
            self.assertEqual([item["content"] for item in pack["items"]], ["Premium $321."])
        await self.store.delete_doc_hash(101)
        self.assertEqual(await self.store.get_ingestion_fingerprints([101]), {})

    async def test_legacy_origin_migration_preserves_ocr_and_requires_reconciliation(self):
        from app.evidence import build_evidence_pack
        async with self.store.pool.acquire() as conn:
            await conn.execute("ALTER TABLE document_embeddings DROP COLUMN source_kind, DROP COLUMN source_content")
            await conn.execute("ALTER TABLE document_hashes DROP COLUMN ingestion_fingerprint")
            await conn.execute("INSERT INTO document_embeddings (document_id, chunk_index, content, title, doc_type) "
                               "VALUES (101, 0, $1, 'Statement', 'invoice'), (101, 9999, 'Invented premium $999.', 'Statement', 'invoice')",
                               "Document: Statement\nType: invoice\nDate: 2099-01-01\n\nPremium $321.")
            await conn.execute("INSERT INTO document_hashes (document_id, content_hash) VALUES (101, 'legacy-ocr-hash')")
            await conn.execute(INIT_SQL)
            await conn.execute(INIT_SQL)
        self.assertEqual(await self.store.get_doc_hash(101), "legacy-ocr-hash")
        self.assertEqual(await self.store.get_ingestion_fingerprints([101]), {101: None})
        rows = await self.store.get_chunks_for_documents([101])
        self.assertEqual(len(rows), 2)
        self.assertEqual([item["content"] for item in build_evidence_pack("premium", {}, rows, [])["items"]], ["Premium $321."])

    async def test_prepared_embedding_writes_and_empty_generation_fails(self):
        self.store.generate_embedding = AsyncMock(side_effect=AssertionError("must not regenerate prepared vector"))
        vector = [1.0] + [0.0] * 3071
        await self.store.store_document_embedding(11, "Prepared text", embedding=vector)
        rows = await self.store.get_chunks_for_documents([11])
        self.assertEqual(rows[0]["content"], "Prepared text")
        self.store.generate_embedding = AsyncMock(return_value=[])
        with self.assertRaises(ValueError):
            await self.store.store_document_embedding(12, "No vector")

    async def test_dimension_mismatch_fails_without_erasing_existing_data(self):
        async with self.store.pool.acquire() as conn:
            await conn.execute("ALTER TABLE document_embeddings ALTER COLUMN embedding TYPE vector(3)")
            await conn.execute("INSERT INTO document_embeddings(document_id,content,embedding) VALUES(1,'keep me','[1,0,0]')")
        try:
            with self.assertRaisesRegex(RuntimeError, "explicit backed-up migration"):
                await self.store._migrate_dimensions()
            async with self.store.pool.acquire() as conn:
                self.assertEqual(await conn.fetchval("SELECT content FROM document_embeddings WHERE document_id=1"), "keep me")
        finally:
            async with self.store.pool.acquire() as conn:
                await conn.execute("TRUNCATE document_embeddings")
                await conn.execute("ALTER TABLE document_embeddings ALTER COLUMN embedding TYPE vector(3072)")


@unittest.skipUnless(os.environ.get("STORAGE_TEST_NEO4J"), "Set STORAGE_TEST_NEO4J for disposable Neo4j")
class RelationshipIntegrityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = GraphStore()
        self.store.driver = AsyncGraphDatabase.driver(local_url("STORAGE_TEST_NEO4J"), auth=None)
        self.store.review_store = AsyncMock()
        async with self.store.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH 'relationship-test-' OR n.paperless_id IN [990101,990102] DETACH DELETE n")
            await session.run("CREATE (:Person {uuid:'relationship-test-a',name:'Alice'}), (:Organization {uuid:'relationship-test-b',name:'Example'}), (:Asset {uuid:'relationship-test-unrelated',name:'Unrelated orphan'})")
        for doc_id in (990101, 990102):
            await self.store.create_document_node(doc_id, "Synthetic", "test", "2026-09-04", "test")

    async def asyncTearDown(self):
        async with self.store.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH 'relationship-test-' OR n.paperless_id IN [990101,990102] DETACH DELETE n")
        await self.store.driver.close()

    async def test_indexed_dates_are_batched_and_missing_sources_do_not_invent_dates(self):
        await self.store.create_document_node(990101, "Undated title", "invoice", "2020-01-01", "test")
        self.assertEqual(await self.store.get_document_dates([990101, 990102, 999999]),
                         {990101: "2020-01-01", 990102: "2026-09-04"})
        self.assertEqual(await self.store.get_document_dates([]), {})

    async def edge(self):
        async with self.store.driver.session() as session:
            row = await (await session.run("MATCH (:Person {uuid:'relationship-test-a'})-[r:WORKS_FOR]->() RETURN properties(r) AS props")).single()
            return row["props"] if row else None

    async def test_shared_support_is_idempotent_and_either_deletion_preserves_other(self):
        for first, second in ((990101, 990102), (990102, 990101)):
            for doc_id in (first, second, first):
                await self.store.create_relationship("relationship-test-a", "Person", "relationship-test-b", "Organization", "WORKS_FOR",
                    {"source_doc": doc_id, "confidence": 0.9, "inferred": False,
                     "evidence_spans": [{"quote": f"Source {doc_id} confirms employment", "start": 0}]})
            edge = await self.edge()
            self.assertEqual(edge["source_doc_ids"], [990101, 990102])
            self.assertEqual(edge["weight"], 2)
            self.assertEqual(len(edge["support_records"]), 2)
            await self.store.delete_document_graph(first)
            edge = await self.edge()
            self.assertEqual(edge["source_doc_ids"], [second])
            self.assertEqual(edge["weight"], 1)
            self.assertIn(str(second), edge["support_records"][0])
        await self.store.delete_document_graph(990101)
        self.assertIsNone(await self.edge())
        # Each purge clears the vector rows of the entities the document supported, and the last one removes them.
        self.assertEqual(self.store.review_store.delete_entity_embeddings.await_count, 3)
        self.assertCountEqual(self.store.review_store.delete_entity_embeddings.await_args.args[0],
                              ["relationship-test-a", "relationship-test-b"])
        async with self.store.driver.session() as session:
            row = await (await session.run("MATCH (n {uuid:'relationship-test-unrelated'}) RETURN count(n) AS count")).single()
            self.assertEqual(row["count"], 1)

    async def exists(self, uuid):
        async with self.store.driver.session() as session:
            row = await (await session.run("MATCH (n {uuid:$uuid}) RETURN count(n) AS count", uuid=uuid)).single()
            return row["count"] == 1

    async def link(self, doc_id):
        await self.store.create_relationship("relationship-test-a", "Person", "relationship-test-b", "Organization", "WORKS_FOR",
            {"source_doc": doc_id, "confidence": 0.9, "inferred": False,
             "evidence_spans": [{"quote": f"Source {doc_id} confirms employment", "start": 0}]})

    async def test_purge_keeps_entity_another_document_just_resolved(self):
        a, b = "relationship-test-a", "relationship-test-b"
        await self.link(990102)
        for uuid in (a, b):
            await self.store.record_entity_source(uuid, 990101)
        await self.store.delete_document_graph(990102)
        self.assertTrue(await self.exists(a) and await self.exists(b))
        await self.link(990101)
        self.assertEqual((await self.edge())["source_doc_ids"], [990101])
        await self.store.delete_document_graph(990101)
        self.assertFalse(await self.exists(a) or await self.exists(b))
        self.assertTrue(await self.exists("relationship-test-unrelated"))

    async def test_purge_removes_entity_whose_edge_was_never_written(self):
        await self.store.record_entity_source("relationship-test-a", 990101)
        await self.store.delete_document_graph(990101)
        self.assertFalse(await self.exists("relationship-test-a"))
        self.assertTrue(await self.exists("relationship-test-b") and await self.exists("relationship-test-unrelated"))

    async def test_purge_keeps_review_anchor_and_unrelated_orphan(self):
        await self.store.record_entity_source("relationship-test-a", 990101)
        await self.store.protect_review_anchor("relationship-test-a")
        await self.store.record_entity_source("relationship-test-b", 990101)
        await self.store.delete_document_graph(990101)
        self.assertTrue(await self.exists("relationship-test-a"))
        self.assertFalse(await self.exists("relationship-test-b"))
        self.assertTrue(await self.exists("relationship-test-unrelated"))


if __name__ == "__main__":
    unittest.main()
