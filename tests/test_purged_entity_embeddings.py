"""A purged or held document leaves no text or reference in the entity vectors of entities that survive it.

Real, disposable Neo4j and PostgreSQL; synthetic documents and a fixed embedding stub only.
"""
import json
import os
import unittest
import uuid
from unittest.mock import AsyncMock, patch

import asyncpg
from neo4j import AsyncGraphDatabase

from tests.runtime import configure_test_environment
configure_test_environment()
from tests.test_storage_integrity import local_url
from app import entity_resolver as module
from app import pipeline
from app.embeddings import EmbeddingsStore, INIT_SQL
from app.graph import GraphStore
from tests.test_ingestion import ClassifierFixture, PaperlessFixture, document

VECTOR = [.01] + [0.] * 3071
FIRST, SECOND, OTHER = 991721, 991722, 991723
NAME = "Quillfeather Holdings"
OTHER_NAME = "Marrowdale Trading"


class StubExtractor:
    """Returns the entities its test set for the document being processed."""
    def __init__(self):
        self.entities = {}

    async def extract(self, title, content, doc_type):
        entities = []
        for name, description in self.entities[title]:
            start = content.index(name)
            entities.append({"name": name, "type": "Organization", "description": description, "confidence": .95,
                             "evidence": [{"start": start, "end": start + len(name), "quote": name}]})
        return {"all_entities": entities, "extraction_coverage": {"status": "complete"}}


@unittest.skipUnless(os.environ.get("STORAGE_TEST_DSN") and os.environ.get("NEO4J_TEST_BOLT"),
                     "Set both disposable localhost PostgreSQL and Neo4j test URLs")
class PurgedEntityEmbeddingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.prefix = f"purged-embedding-{uuid.uuid4()}-"
        self.store = EmbeddingsStore()
        dsn = local_url("STORAGE_TEST_DSN")
        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public; CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            await connection.execute("CREATE SCHEMA IF NOT EXISTS purged_embedding_test")
        finally:
            await connection.close()
        self.store.pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2,
            server_settings={"search_path": "purged_embedding_test,public"})
        async with self.store.pool.acquire() as conn:
            await conn.execute(INIT_SQL)
            await conn.execute("TRUNCATE entity_embeddings, entity_review_decisions, entity_merge_journal")
        self.graph = GraphStore()
        self.graph.review_store = self.store
        self.graph.new_uuid = lambda: self.prefix + str(uuid.uuid4())
        self.graph.driver = AsyncGraphDatabase.driver(local_url("NEO4J_TEST_BOLT"), auth=None)
        self.resolver = module.EntityResolver()
        self.extractor = StubExtractor()
        self.paperless = PaperlessFixture([])
        self.patches = [patch.object(self.store, "generate_embedding", AsyncMock(return_value=VECTOR)),
                        patch.object(self.store, "generate_embeddings",
                                     AsyncMock(side_effect=lambda texts: [VECTOR for _ in texts])),
                        patch.object(module, "graph_store", self.graph),
                        patch.object(module, "embeddings_store", self.store),
                        patch.object(pipeline, "paperless_client", self.paperless),
                        patch.object(pipeline, "classifier", ClassifierFixture()),
                        patch.object(pipeline, "extractor", self.extractor),
                        patch.object(pipeline, "graph_store", self.graph),
                        patch.object(pipeline, "embeddings_store", self.store),
                        patch.object(pipeline, "entity_resolver", self.resolver),
                        patch.object(pipeline, "_generate_document_summary", AsyncMock(return_value=""))]
        for item in self.patches:
            item.start()
        self.addCleanup(lambda: [item.stop() for item in reversed(self.patches)])

    async def asyncTearDown(self):
        await self.reset()
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM document_embeddings WHERE document_id = ANY($1::int[])", [FIRST, SECOND, OTHER])
            await conn.execute("DELETE FROM document_hashes WHERE document_id = ANY($1::int[])", [FIRST, SECOND, OTHER])
        await self.graph.driver.close()
        await self.store.close()

    async def ingest(self, doc_id, entities):
        self.extractor.entities[f"Document {doc_id}"] = entities
        doc = document(doc_id, "\n".join(f"{name} signed." for name, _ in entities))
        result = await pipeline.process_document(doc, force=True, skip_tag_ids=set())
        self.assertEqual(result["status"], "processed", result)

    async def entity_uuid(self, name):
        async with self.graph.driver.session() as session:
            row = await (await session.run("MATCH (n {name: $name}) WHERE n.uuid STARTS WITH $prefix RETURN n.uuid AS uuid",
                                           name=name, prefix=self.prefix)).single()
        return row["uuid"] if row else None

    async def retrieved(self, query):
        """What entity vector and keyword search hand to the answer prompt for this query."""
        return [*await self.store.entity_vector_search(query), *await self.store.entity_keyword_search(query)]

    def assert_no_trace(self, rows, doc_id, secret):
        for row in rows:
            for text in (row["content"], row["entity_name"]):
                self.assertNotIn(secret, text)
                self.assertNotIn(f"doc {doc_id}", text)

    async def reset(self):
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix OR n.paperless_id IN $docs DETACH DELETE n",
                              prefix=self.prefix, docs=[FIRST, SECOND, OTHER])
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM entity_embeddings WHERE starts_with(entity_uuid, $1)", self.prefix)

    async def test_shared_entity_keeps_no_text_of_a_purged_or_held_document(self):
        # The document ingested last wrote the row; it is purged, or held instead.
        first, last = FIRST, SECOND
        for held in (False, True):
            with self.subTest(held=held):
                await self.reset()
                for doc_id in (first, last):
                    await self.ingest(doc_id, [(NAME, f"private fixture text from {doc_id}")])
                shared = await self.entity_uuid(NAME)
                self.assertTrue([r for r in await self.retrieved(NAME) if f"doc {last}" in r["content"]])  # the leak
                if held:
                    self.assertEqual((await pipeline.purge_stale_document(last, held=True))["status"], "processed")
                else:
                    await pipeline.purge_document_index(last)
                self.assertIsNotNone(await self.graph.get_node(shared))  # the other document still supports it
                self.assert_no_trace(await self.retrieved(NAME), last, f"private fixture text from {last}")

    async def test_review_anchor_stays_in_the_graph_without_its_vector(self):
        await self.ingest(FIRST, [(NAME, "private fixture text from 991721")])
        anchor = await self.entity_uuid(NAME)
        await self.graph.protect_review_anchor(anchor)
        await pipeline.purge_document_index(FIRST)
        node = await self.graph.get_node(anchor)
        self.assertIsNotNone(node)
        self.assertTrue(node["properties"]["review_anchor"])
        self.assertEqual(await self.retrieved(NAME), [])

    async def test_resolver_does_not_rebuild_a_missing_row_from_the_nodes_old_description(self):
        await self.ingest(FIRST, [(NAME, "private fixture text from 991721")])  # creates the node and its description
        await self.ingest(SECOND, [(NAME, "shared")])
        await pipeline.purge_document_index(FIRST)  # the node's creator; SECOND still supports the node
        node = await self.entity_uuid(NAME)
        self.assertEqual(await self.resolver.resolve(NAME, "Organization", OTHER), node)  # binds the survivor, row missing
        self.assert_no_trace(await self.retrieved(NAME), FIRST, "private fixture text from 991721")
        self.assertTrue([r for r in await self.retrieved(NAME) if r["entity_uuid"] == node])  # a row exists again

    async def test_a_document_that_fails_before_its_entity_vectors_is_repaired_by_a_retry_or_the_next_document(self):
        names = [(NAME, "shared"), (OTHER_NAME, "new")]
        async def rows():
            async with self.store.pool.acquire() as conn:
                return {r["entity_name"] for r in await conn.fetch(
                    "SELECT entity_name FROM entity_embeddings WHERE starts_with(entity_uuid, $1)", self.prefix)}
        for repair in ("retry", "next document"):
            with self.subTest(repair=repair):
                await self.reset()
                await self.ingest(FIRST, [(NAME, "shared")])
                await self.ingest(SECOND, [(NAME, "shared")])
                self.extractor.entities[f"Document {SECOND}"] = names
                doc = document(SECOND, "\n".join(f"{name} signed." for name, _ in names))
                self.store.generate_embedding.reset_mock()
                with patch.object(self.store, "generate_embeddings",
                                  AsyncMock(side_effect=[[VECTOR], RuntimeError("Embedding generation failed")])):
                    self.assertEqual((await pipeline.process_document(doc, skip_tag_ids=set()))["status"], "error")
                self.assertEqual(await rows(), set())  # the purge deleted the shared row; the new entity never had one
                self.assertIsNotNone(await self.entity_uuid(OTHER_NAME))
                self.assertIsNone(await self.store.get_doc_hash(SECOND))  # so the next sync selects it again
                if repair == "retry":
                    self.assertEqual((await pipeline.process_document(doc, skip_tag_ids=set()))["status"], "processed")
                else:
                    await self.ingest(OTHER, names)
                self.assertEqual(await rows(), {NAME, OTHER_NAME})
                self.store.generate_embedding.assert_not_awaited()  # batched requests only

    async def test_backfill_after_a_purge_does_not_restore_the_purged_documents_text(self):
        from scripts.backfill_entity_embeddings import backfill_entity_embeddings
        await self.ingest(FIRST, [(NAME, "private fixture text from 991721")])  # creates the node and its description
        await self.ingest(SECOND, [(NAME, "shared")])
        await pipeline.purge_document_index(FIRST)
        node = await self.entity_uuid(NAME)
        self.assertEqual(await self.retrieved(NAME), [])
        report = await backfill_entity_embeddings(self.store, self.graph.driver, apply=True)
        self.assertGreaterEqual(report["inserted"], 1)
        rows = await self.retrieved(NAME)
        self.assertTrue([r for r in rows if r["entity_uuid"] == node])  # the supported entity is searchable again
        self.assert_no_trace(rows, FIRST, "private fixture text from 991721")

    async def test_backfill_leaves_an_unsupported_review_anchor_without_a_vector(self):
        from scripts.backfill_entity_embeddings import backfill_entity_embeddings
        await self.ingest(FIRST, [(NAME, "private fixture text from 991721")])
        anchor = await self.entity_uuid(NAME)
        await self.graph.protect_review_anchor(anchor)
        await pipeline.purge_document_index(FIRST)
        await backfill_entity_embeddings(self.store, self.graph.driver, apply=True)
        self.assertIsNotNone(await self.graph.get_node(anchor))
        self.assertEqual(await self.retrieved(NAME), [])

    async def seed_retained_title(self, suffix, title, quote):
        """A node that a remaining document binds, and whose `name` that document may not quote."""
        node = self.prefix + suffix
        async with self.graph.driver.session() as session:
            await session.run("CREATE (:Organization {uuid:$uuid, name:$name, entity_type:'Organization', source_doc_ids:[$doc]})",
                              uuid=node, name=title, doc=OTHER)
        await self.graph.create_document_node(OTHER, "Synthetic source", "test", "2026-09-06", "synthetic")
        await self.graph.create_relationship(str(OTHER), "Document", node, "Organization", "MENTIONS", {
            "source_doc": OTHER, "evidence_json": json.dumps([{"start": 0, "end": len(quote), "quote": quote}])})
        return node

    async def test_backfill_indexes_a_title_only_when_a_remaining_document_quotes_it(self):
        from scripts.backfill_entity_embeddings import backfill_entity_embeddings
        supported = await self.seed_retained_title("supported", "Hollowmere Annex", "Hollowmere Annex signed.")
        unsupported = await self.seed_retained_title("unsupported", "Private Retained Title", "Hollowmere Trust signed.")
        report = await backfill_entity_embeddings(self.store, self.graph.driver)
        self.assertEqual(report["missing"], 1)  # the dry run counts only what apply would index
        await backfill_entity_embeddings(self.store, self.graph.driver, apply=True)
        self.assertEqual({r["entity_uuid"] for r in await self.retrieved("Hollowmere Annex")} & {supported, unsupported}, {supported})
        self.assertEqual([r for r in await self.retrieved("Private Retained Title") if r["entity_uuid"] == unsupported], [])
        self.assertIsNotNone(await self.graph.get_node(unsupported))  # the graph entity stays

    async def test_a_decomposed_quote_supports_the_same_title(self):
        from scripts.backfill_entity_embeddings import backfill_entity_embeddings
        import unicodedata
        title = "Caf\u00e9 Holdings"
        node = await self.seed_retained_title("accent", title, unicodedata.normalize("NFD", title) + " signed.")
        await backfill_entity_embeddings(self.store, self.graph.driver, apply=True)
        self.assertTrue([r for r in await self.retrieved("Holdings") if r["entity_uuid"] == node])

    async def test_unrelated_vectors_stay_usable_and_a_second_cleanup_is_safe(self):
        await self.ingest(FIRST, [(NAME, "private fixture text from 991721")])
        await self.ingest(SECOND, [(NAME, "shared")])
        await self.ingest(OTHER, [(OTHER_NAME, "unrelated fixture text from 991723")])
        other = await self.entity_uuid(OTHER_NAME)
        before = await self.retrieved(OTHER_NAME)
        await pipeline.purge_document_index(FIRST)
        await pipeline.purge_document_index(FIRST)
        after = await self.retrieved(OTHER_NAME)
        self.assertEqual([r for r in after if r["entity_uuid"] == other], [r for r in before if r["entity_uuid"] == other])
        self.assertTrue([r for r in after if r["entity_uuid"] == other])
        self.assert_no_trace(await self.retrieved(NAME), FIRST, "private fixture text from 991721")


if __name__ == "__main__":
    unittest.main()
