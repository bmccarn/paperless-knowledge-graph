"""Ingestion sends embedding inputs in batches without changing which vector belongs to which input."""
import hashlib
import json
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from tests.runtime import configure_test_environment

configure_test_environment()

from app import pipeline
from app.embeddings import EMBEDDING_DIMENSIONS, chunk_text, embeddings_store as store
from app.embeddings import entity_embedding_text
from app.entity_bindings import ResolvedEntity
from app.record_names import record_description, record_display_name


def vector_for(text):
    """The per-item fixture: the vector the provider returns for one input."""
    vector = [0.0] * EMBEDDING_DIMENSIONS
    vector[0] = int(hashlib.sha256(text.encode()).hexdigest()[:8], 16) / 2 ** 32
    vector[1] = float(len(text))
    return vector


class ProviderFixture:
    """Returns data in reverse order, each row carrying its true index, as a provider may."""
    def __init__(self, corrupt=None):
        self.requests = []
        self.corrupt = corrupt

    async def create(self, *, model, input):
        inputs = [input] if isinstance(input, str) else list(input)
        self.requests.append(inputs)
        rows = [SimpleNamespace(index=i, embedding=vector_for(text)) for i, text in enumerate(inputs)]
        rows.reverse()
        return SimpleNamespace(data=self.corrupt(rows) if self.corrupt else rows)


class PoolFixture:
    def __init__(self):
        self.writes = []

    @asynccontextmanager
    async def acquire(self):
        yield self

    async def execute(self, sql, *args):
        self.writes.append(("document", args[0], args[1], args[2], json.loads(args[5])))

    async def fetchval(self, sql, *args):
        self.writes.append(("entity", args[0], args[3], json.loads(args[4])))
        return args[0]


def long_document():
    paragraphs = [f"Paragraph {i}. " + "Synthetic statement. " * 40 for i in range(30)]
    return "\n\n".join(paragraphs)


def short_reply(rows):
    return rows[:-1]


def duplicate_index(rows):
    rows[0].index = rows[1].index
    return rows


def out_of_range_index(rows):
    rows[0].index = len(rows)
    return rows


def boolean_index(rows):
    for row in rows:
        if row.index == 1:
            row.index = True  # True == 1 would otherwise pass as index 1
    return rows


def wrong_dimension(rows):
    rows[0].embedding = rows[0].embedding[:-1]
    return rows


def empty_vector(rows):
    rows[0].embedding = []
    return rows


def component(value, row=0, position=3):
    def corrupt(rows):
        rows[row].embedding = list(rows[row].embedding)
        rows[row].embedding[position] = value
        return rows
    corrupt.__name__ = f"component_{value!r}"
    return corrupt


# pgvector refuses each of these: overflow past float32, NaN and infinity. A boolean or a string is not a number.
BAD_COMPONENTS = [1e39, -1e39, 3.4028236e38, float("nan"), float("inf"), float("-inf"), True, "1.5", None, 10 ** 400]
# pgvector stores each of these: zero, an integer, underflow, a denormal and the float32 maximum.
GOOD_COMPONENTS = [0, -0.0, 3, 1e-50, 1.5e-45, 3.4028234663852886e38, -3.4028234663852886e38, 3.4028235677973366e38]


class BatchedEmbeddingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.pool = PoolFixture()
        self.set_hash = AsyncMock()
        self.purge = AsyncMock()
        self.extracted = {"parties": [], "all_entities": [], "confidence": .9,
                          "extraction_coverage": {"status": "complete"}}

    def run_document(self, provider, content, *, entities=(), records=()):
        self.created = []

        async def create_node(label, props):
            self.created.append((label, props))
            return f"record-{len(self.created)}"

        async def resolve(doc_id, node, doc_type, extracted, *, bindings):
            for uuid, name, kind, description in entities:
                bindings.resolved[name] = ResolvedEntity(uuid, kind, name, description)
            for label, props in records:  # the real writer: it queues each named record on the bindings
                await pipeline._attach(node, label, props, {"source_doc": doc_id})
        patches = [
            patch.object(store, "pool", self.pool),
            patch.object(store.openai, "embeddings", provider),
            patch.object(pipeline.paperless_client, "get_skip_tag_ids", AsyncMock(return_value=set())),
            patch.object(pipeline.paperless_client, "has_any_tag", return_value=False),
            patch.object(store, "get_doc_hash", AsyncMock(return_value=None)),
            patch.object(store, "get_ingestion_fingerprints", AsyncMock(return_value={})),
            patch.object(store, "delete_doc_hash", AsyncMock()),
            patch.object(store, "delete_extraction_failure", AsyncMock()),
            patch.object(store, "record_extraction_failure", AsyncMock()),
            patch.object(store, "set_doc_hash", self.set_hash),
            patch.object(pipeline, "purge_document_index", self.purge),
            patch.object(pipeline.graph_store, "create_document_node", AsyncMock(return_value="1")),
            patch.object(pipeline.classifier, "classify", AsyncMock(return_value={"doc_type": "general", "confidence": 1.0})),
            patch.object(pipeline.extractor, "extract", AsyncMock(return_value=self.extracted)),
            patch.object(pipeline, "_generate_document_summary", AsyncMock(return_value="Synthetic summary")),
            patch.object(pipeline.graph_store, "create_node", create_node),
            patch.object(pipeline, "_create_relationship", AsyncMock()),
            patch.object(pipeline, "_process_extraction", resolve),
            patch.object(pipeline, "_process_implied_relationships", AsyncMock()),
            patch.object(pipeline, "invalidate_on_sync"),
            patch("app.retry.asyncio.sleep", AsyncMock()),
        ]
        class Stack:
            async def run(inner):
                for item in patches:
                    item.start()
                try:
                    return await pipeline.process_document({"id": 7, "title": "Synthetic", "content": content})
                finally:
                    for item in reversed(patches):
                        item.stop()
        return Stack().run()

    async def test_ten_chunk_document_sends_one_chunk_request_with_each_vector_on_its_own_chunk(self):
        content = long_document()
        chunks = chunk_text(content, chunk_size=4000, overlap=800)
        self.assertEqual(len(chunks), 10)
        provider = ProviderFixture()
        result = await self.run_document(provider, content)
        self.assertEqual(result["status"], "processed", result)
        self.assertEqual(len(provider.requests), 1)  # ten chunks and the summary share one request
        texts = provider.requests[0]
        self.assertEqual(len(texts), 11)
        stored = [w for w in self.pool.writes if w[0] == "document"]
        self.assertEqual([w[2] for w in stored], list(range(10)) + [9999])
        for _, _, index, text, vector in stored:
            self.assertEqual(vector, vector_for(text))
            self.assertEqual(len(vector), EMBEDDING_DIMENSIONS)
        self.assertEqual([w[3] for w in stored], texts)
        self.set_hash.assert_awaited_once()

    async def test_entity_vectors_use_one_request_and_match_the_per_item_text(self):
        entities = [(f"uuid-{i}", f"Synthetic Entity {i}", "Organization", f"Description {i}") for i in range(10)]
        provider = ProviderFixture()
        result = await self.run_document(provider, "Short source text.", entities=entities)
        self.assertEqual(result["status"], "processed", result)
        entity_requests = [r for r in provider.requests if any("type: Organization" in t for t in r)]
        self.assertEqual(len(entity_requests), 1)
        stored = [w for w in self.pool.writes if w[0] == "entity"]
        self.assertEqual([w[1] for w in stored], [e[0] for e in entities])
        for (uuid, name, kind, description), (_, _, _, vector) in zip(entities, stored):
            content = f"{name} | {kind.lower()} | {description} | from doc 7"
            expected = vector_for(f"{name} | type: {kind} | {content}")  # generate_rich_embedding's text
            self.assertEqual(vector, expected)

    async def test_batch_matches_per_item_vectors_by_input_order_and_dimension(self):
        provider = ProviderFixture()
        texts = [f"input {i} " + "x" * i for i in range(5)] + ["y" * 30000]
        with patch.object(store.openai, "embeddings", provider):
            batch = await store.generate_embeddings(texts)
            single = [await store.generate_embedding(text) for text in texts]
        self.assertEqual(batch, single)
        self.assertEqual(batch[-1], vector_for("y" * 24000))  # same cut as a per-item request
        self.assertTrue(all(len(v) == EMBEDDING_DIMENSIONS for v in batch))

    async def test_requests_stay_within_the_batch_size_and_keep_order(self):
        provider = ProviderFixture()
        texts = [f"input {i}" for i in range(70)]
        with patch.object(store.openai, "embeddings", provider):
            batch = await store.generate_embeddings(texts)
        self.assertEqual([len(r) for r in provider.requests], [32, 32, 6])
        self.assertEqual(batch, [vector_for(t) for t in texts])
        with patch.object(store.openai, "embeddings", provider):
            self.assertEqual(await store.generate_embeddings([]), [])
        self.assertEqual(len(provider.requests), 3)

    async def test_invalid_replies_attach_no_vector_and_never_mark_the_document_complete(self):
        for corrupt in (short_reply, duplicate_index, out_of_range_index, boolean_index, wrong_dimension, empty_vector):
            with self.subTest(corrupt=corrupt.__name__):
                self.pool.writes.clear()
                self.set_hash.reset_mock()
                self.purge.reset_mock()
                result = await self.run_document(ProviderFixture(corrupt), long_document())
                self.assertEqual(result, {"doc_id": 7, "status": "error", "error": "Embedding generation failed"})
                self.assertEqual(self.pool.writes, [])
                self.purge.assert_not_awaited()  # the previous index stays usable
                self.set_hash.assert_not_awaited()

    async def test_a_component_pgvector_would_refuse_fails_the_batch_whichever_row_carries_it(self):
        for value in BAD_COMPONENTS:
            for row in (0, 1):
                with self.subTest(value=repr(value), row=row):
                    texts = ["first", "second"]
                    with patch.object(store.openai, "embeddings", ProviderFixture(component(value, row))), \
                            patch("app.retry.asyncio.sleep", AsyncMock()):
                        with self.assertRaisesRegex(RuntimeError, "Embedding generation failed"):
                            await store.generate_embeddings(texts)

    async def test_every_supported_component_still_passes_and_keeps_its_place(self):
        texts = ["first", "second", "third"]
        for number, value in enumerate(GOOD_COMPONENTS):
            with self.subTest(value=repr(value)):
                with patch.object(store.openai, "embeddings", ProviderFixture(component(value, row=number % 3))):
                    batch = await store.generate_embeddings(texts)
                self.assertEqual(len(batch), 3)
                self.assertEqual([v[0] for v in batch], [vector_for(t)[0] for t in texts])  # reversed rows still map by index
                self.assertEqual(batch[2 - number % 3][3], value)  # the fixture replies in reverse, so reversed row n is input 2 - n

    async def test_an_invalid_entity_reply_writes_no_entity_and_never_marks_the_document_complete(self):
        entities = [(f"uuid-{i}", f"Synthetic Entity {i}", "Organization", "d") for i in range(3)]
        def corrupt_entities(rows):
            return short_reply(rows) if len(rows) == 3 else rows
        result = await self.run_document(ProviderFixture(corrupt_entities), "Short source text.", entities=entities)
        self.assertEqual(result["status"], "error", result)
        self.assertEqual([w for w in self.pool.writes if w[0] == "entity"], [])
        self.set_hash.assert_not_awaited()

    RECORDS = [("InsurancePolicy", {"policy_number": "KT-9030", "coverage_type": "auto", "provider": "Bayview Mutual"}),
               ("MedicalResult", {"test_name": "LDL cholesterol", "value": "131", "unit": "mg/dL", "flag": "H"}),
               ("InsurancePolicy", {"policy_number": "KT-9030", "coverage_type": "auto", "provider": "Other Mutual"}),
               ("Contract", {"type": "", "effective_date": ""})]  # no usable field: no name, no vector

    async def test_records_and_entities_share_one_request_and_each_vector_lands_on_its_own_node(self):
        entities = [(f"uuid-{i}", f"Synthetic Entity {i}", "Organization", f"Description {i}") for i in range(3)]
        provider = ProviderFixture()  # replies in reverse order, each row carrying its index
        result = await self.run_document(provider, "Short source text.", entities=entities, records=self.RECORDS)
        self.assertEqual(result["status"], "processed", result)
        node_requests = [r for r in provider.requests if any("type: " in t for t in r)]
        self.assertEqual(len(node_requests), 1)  # three entities and three named records
        self.assertEqual(len(node_requests[0]), 6)
        stored = {w[1]: (w[2], w[3]) for w in self.pool.writes if w[0] == "entity"}
        self.assertEqual(list(stored), ["uuid-0", "uuid-1", "uuid-2", "record-1", "record-2", "record-3"])
        for uuid, name, kind, description in entities:
            content = f"{name} | {kind.lower()} | {description} | from doc 7"
            self.assertEqual(stored[uuid], (content, vector_for(entity_embedding_text(name, kind, content))))
        # Records: the display name and every field are embedded, whatever order the provider answered in.
        for number, (label, props) in enumerate(self.RECORDS[:3], start=1):
            name, text = record_display_name(label, props), record_description(label, props)
            self.assertEqual(stored[f"record-{number}"], (text, vector_for(entity_embedding_text(name, label, text))))
        # Two records with one display name are two nodes with their own rows, and none carries a name.
        self.assertEqual([props.get("display_name") for _, props in self.created],
                         ["Policy KT-9030 · Auto", "LDL cholesterol 131 mg/dL", "Policy KT-9030 · Auto", None])
        self.assertTrue(all("name" not in props for _, props in self.created))
        self.set_hash.assert_awaited_once()

    async def test_an_invalid_reply_for_entities_and_records_writes_neither_and_never_marks_the_document_complete(self):
        entities = [("uuid-0", "Synthetic Entity 0", "Organization", "d")]
        def corrupt(rows):
            return short_reply(rows) if len(rows) == 4 else rows  # the request of one entity and three records
        result = await self.run_document(ProviderFixture(corrupt), "Short source text.", entities=entities, records=self.RECORDS)
        self.assertEqual(result["status"], "error", result)
        self.assertEqual([w for w in self.pool.writes if w[0] == "entity"], [])
        self.set_hash.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
