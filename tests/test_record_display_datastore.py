"""Record display names across real, disposable Neo4j and PostgreSQL. Synthetic data only; no model calls."""
import os
import unittest
import uuid
from unittest.mock import AsyncMock, patch

import asyncpg
from neo4j import AsyncGraphDatabase

from tests.runtime import configure_test_environment
configure_test_environment()
from tests.test_storage_integrity import local_url
from app import entity_resolver as resolver_module, pipeline
from app.embeddings import EmbeddingsStore, INIT_SQL, VECTOR_VALUE_LIMIT, entity_embedding_text, is_vector_value_list
from app.entity_bindings import DocumentBindings, ResolvedEntity
from app.graph import GraphStore
from tests.test_embedding_batching import ProviderFixture, component, vector_for
from scripts.backfill_entity_embeddings import backfill_entity_embeddings
from scripts.backfill_record_display_names import backfill_record_display_names

DOC = 991721
POLICY = {"policy_number": "KT-9030", "coverage_type": "auto", "provider": "Bayview Mutual", "premium": ""}
LAB = {"test_name": "LDL cholesterol", "value": "131", "unit": "mg/dL", "flag": "H", "reference_range": "<100"}


@unittest.skipUnless(os.environ.get("STORAGE_TEST_DSN") and os.environ.get("NEO4J_TEST_BOLT"),
                     "Set both disposable localhost PostgreSQL and Neo4j test URLs")
class RecordDisplayNameDatastoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.prefix = f"record-names-{uuid.uuid4()}-"
        dsn = local_url("STORAGE_TEST_DSN")
        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public; CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            await connection.execute("CREATE SCHEMA IF NOT EXISTS record_names_test")
        finally:
            await connection.close()
        self.store = EmbeddingsStore()
        self.store.pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2,
            server_settings={"search_path": "record_names_test,public"})
        async with self.store.pool.acquire() as conn:
            await conn.execute(INIT_SQL)
        self.graph = GraphStore()
        self.graph.review_store = self.store
        self.graph.new_uuid = lambda: self.prefix + str(uuid.uuid4())
        self.graph.driver = AsyncGraphDatabase.driver(local_url("NEO4J_TEST_BOLT"), auth=None)
        self.model = AsyncMock(return_value=[.01] + [0.] * 3071)
        patches = [patch.object(self.store, "generate_embedding", self.model),
                   patch.object(pipeline, "graph_store", self.graph), patch.object(pipeline, "embeddings_store", self.store),
                   patch.object(resolver_module, "graph_store", self.graph),
                   patch.object(resolver_module, "embeddings_store", self.store)]
        for item in patches:
            item.start()
        self.addCleanup(lambda: [item.stop() for item in reversed(patches)])
        await self.forget_document()
        await self.graph.create_document_node(DOC, "Synthetic record source", "general", "2026-09-07", "synthetic")

    async def forget_document(self):
        await self.store.delete_doc_hash(DOC)
        await self.store.delete_document_embeddings(DOC)
        await self.store.delete_extraction_failure(DOC)
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM entity_merge_journal WHERE starts_with(merge_id, $1)", self.prefix)

    async def asyncTearDown(self):
        await self.forget_document()
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix OR n.paperless_id = $doc DETACH DELETE n",
                              prefix=self.prefix, doc=DOC)
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM entity_embeddings WHERE starts_with(entity_uuid, $1)", self.prefix)
        await self.graph.driver.close()
        await self.store.close()

    async def attach(self, label, props, rel="CONTAINS_RESULT"):
        return await pipeline._attach(str(DOC), label, props, {"source_doc": DOC}, rel)

    async def vector(self, node_uuid):
        async with self.store.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT entity_name, entity_type, content FROM entity_embeddings WHERE entity_uuid=$1", node_uuid)
            return dict(row) if row else None

    async def search(self, query, **options):
        return [row["properties"] for row in await self.graph.search_nodes(query, exclude_documents=True, **options)
                if row["properties"]["uuid"].startswith(self.prefix)]

    async def test_search_finds_a_policy_by_number_and_a_lab_result_by_test_name(self):
        policy = await self.attach("InsurancePolicy", POLICY)
        lab = await self.attach("MedicalResult", LAB)
        found = await self.search("KT-9030")
        self.assertEqual([(row["uuid"], row["display_name"]) for row in found], [(policy, "Policy KT-9030 · Auto")])
        self.assertNotIn("name", found[0])
        self.assertEqual([row["uuid"] for row in await self.search("cholesterol")], [lab])
        self.assertEqual([row["uuid"] for row in await self.search("ldl 131")], [lab])
        for sort in ("title", "documents"):
            self.assertEqual([row["uuid"] for row in await self.search("cholesterol", sort=sort, graph_fields=True)], [lab])

    async def test_pages_name_a_record_by_its_display_name(self):
        policy = await self.attach("InsurancePolicy", POLICY)
        lab = await self.attach("MedicalResult", LAB)
        person = await self.graph.create_node("Person", {"name": "Synthetic Holder"})
        await self.graph.create_relationship(person, "Person", policy, "InsurancePolicy", "HOLDS", {"source_doc": DOC})
        await self.graph.create_relationship(policy, "InsurancePolicy", lab, "MedicalResult", "RELATED_TO", {"source_doc": DOC})
        expected = "Policy KT-9030 · Auto"
        summary = await self.graph.get_node_summary(policy)
        self.assertEqual(summary["focus"]["name"], expected)
        self.assertEqual({link["neighbor"]["id"]: link["neighbor"]["name"] for link in summary["links"]}[lab],
                         "LDL cholesterol 131 mg/dL")
        self.assertEqual({link["neighbor"]["id"]: link["neighbor"]["name"] for link in
                          (await self.graph.get_node_summary(person))["links"]}, {policy: expected})
        names = {row[0]: row[2] for row in (await self.graph.get_overview())["nodes"]}
        self.assertEqual((names[policy], names[lab]), (expected, "LDL cholesterol 131 mg/dL"))
        page = await self.graph.get_relationships(entity=policy)
        self.assertEqual({page["nodes"][policy]["name"], page["nodes"][lab]["name"]}, {expected, "LDL cholesterol 131 mg/dL"})
        await self.graph.create_relationship(str(DOC), "Document", policy, "InsurancePolicy", "MENTIONS", {"source_doc": DOC})
        self.assertEqual((await self.graph.get_mentions())["nodes"][policy]["name"], expected)
        self.assertEqual((await self.graph.get_entity_name(policy))["name"], expected)
        paths = await self.graph.find_paths(person, lab, max_len=2, k=3, exclude=[], allow_inferred=True, owner=None, timeout=10)
        self.assertEqual(paths["nodes"][policy]["name"], expected)

    async def test_two_records_with_one_display_name_stay_two_nodes_and_no_mention_binds_to_them(self):
        first = await self.attach("InsurancePolicy", POLICY)
        second = await self.attach("InsurancePolicy", {**POLICY, "provider": "Other Mutual"})
        self.assertNotEqual(first, second)
        nodes = [(await self.graph.get_node(u))["properties"] for u in (first, second)]
        self.assertEqual([n["display_name"] for n in nodes], ["Policy KT-9030 · Auto"] * 2)
        self.assertTrue(all("name" not in n for n in nodes))
        # A model-extracted policy that carries the same words resolves to its own node, not to a record.
        bound = await resolver_module.EntityResolver().resolve("Policy KT-9030 · Auto", "InsurancePolicy", DOC)
        self.assertNotIn(bound, (first, second))
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n {uuid: $uuid}) SET n.uuid = $new", uuid=bound, new=self.prefix + "extracted")
        self.assertEqual(len(await self.graph.get_entities_by_type("InsurancePolicy")), 3)

    async def test_display_name_backfill_is_additive_and_a_second_run_changes_nothing(self):
        async def legacy(label, _key, **props):
            return await self.graph.create_node(label, props)
        policy = await legacy("InsurancePolicy", "policy", **POLICY)
        lab = await legacy("MedicalResult", "lab", **LAB)
        address = await legacy("Address", "address", full_address="12 Wharf Rd, Calder Bay 01234")
        await legacy("Contract", "empty", type="", effective_date="")
        named = await legacy("FinancialItem", "named", name="Premium, May 2026", type="invoice", amount="5")
        kept = await legacy("Contract", "kept", type="Lease", display_name="Kept as is")
        before = (await self.graph.get_node(named))["properties"]

        dry = await backfill_record_display_names(self.graph.driver, batch_size=2)
        self.assertGreaterEqual(dry["missing"], 3)
        self.assertIsNone((await self.graph.get_node(policy))["properties"].get("display_name"))
        report = await backfill_record_display_names(self.graph.driver, apply=True, batch_size=2)
        self.assertEqual((report["missing"], report["updated"]), (dry["missing"], dry["missing"]))
        props = {u: (await self.graph.get_node(u))["properties"] for u in (policy, lab, address, named, kept)}
        self.assertEqual(props[policy]["display_name"], "Policy KT-9030 · Auto")
        self.assertEqual(props[lab]["display_name"], "LDL cholesterol 131 mg/dL")
        self.assertEqual(props[address]["display_name"], "12 Wharf Rd, Calder Bay 01234")
        self.assertEqual(props[kept]["display_name"], "Kept as is")
        self.assertEqual(props[named], before)  # a node that has a name is left alone
        self.assertTrue(all(props[u].get("name") is None for u in (policy, lab, address)))
        again = await backfill_record_display_names(self.graph.driver, apply=True, batch_size=2)
        self.assertEqual((again["missing"], again["updated"]), (0, 0))

    async def test_merging_addresses_names_the_survivor_from_its_own_fields(self):
        survivor = await self.graph.create_node("Address", {"full_address": "14 Larkspur Court Springfield IL 62701"})
        copy = await self.attach("Address", {"full_address": "14 LARKSPUR COURT SPRINGFIELD IL 62701"}, "LOCATED_AT")
        merged = await self.graph.merge_entities(survivor, copy, merge_id=self.prefix + "m1")
        self.assertEqual(merged["properties"]["display_name"], "14 Larkspur Court Springfield IL 62701")

    async def test_undo_of_an_older_merge_ignores_a_display_name_the_backfill_added_later(self):
        old_survivor = await self.graph.create_node("Address", {"full_address": "9 Pier St, Calder Bay 01234"})
        old_copy = await self.graph.create_node("Address", {"full_address": "9 PIER ST CALDER BAY 01234"})
        await self.graph.merge_entities(old_survivor, old_copy, merge_id=self.prefix + "m2")
        # Merges made before display names existed have none in their after-image.
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n {uuid: $uuid}) REMOVE n.display_name", uuid=old_survivor)
        await backfill_record_display_names(self.graph.driver, apply=True)
        self.assertEqual((await self.graph.get_node(old_survivor))["properties"]["display_name"], "9 Pier St, Calder Bay 01234")
        journal = await self.store.get_merge_journal(self.prefix + "m2")
        for node in journal["after_image"]["nodes"]:
            node["props"].pop("display_name", None)
        self.assertEqual(await self.graph.unmerge_entities(journal), "restored")
        # Both restored records are named from their own fields.
        names = [(await self.graph.get_node(u))["properties"] for u in (old_survivor, old_copy)]
        self.assertEqual([n["display_name"] for n in names], ["9 Pier St, Calder Bay 01234", "9 PIER ST CALDER BAY 01234"])

    async def test_reprocessing_a_document_removes_its_record_nodes_and_their_vectors(self):
        lab = await self.attach("MedicalResult", LAB)
        await self.store.store_entity_embedding(lab, "LDL cholesterol 131 mg/dL", "MedicalResult")
        self.assertIsNotNone(await self.vector(lab))
        await self.graph.delete_document_graph(DOC)
        self.assertIsNone(await self.graph.get_node(lab))
        self.assertIsNone(await self.vector(lab))

    async def test_drift_fallback_after_a_merge_keeps_the_survivor_named(self):
        survivor = await self.graph.create_node("Address", {"full_address": "5 Dock Rd, Calder Bay 01234"})
        copy = await self.graph.create_node("Address", {"full_address": "5 DOCK RD CALDER BAY 01234"})
        await self.graph.merge_entities(survivor, copy, merge_id=self.prefix + "m3")  # the merge adds the survivor's display name
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n {uuid: $uuid}) SET n.note = 'edited later'", uuid=survivor)
        self.assertTrue(await self.graph.reset_unmerged_fields(await self.store.get_merge_journal(self.prefix + "m3")))
        props = (await self.graph.get_node(survivor))["properties"]
        self.assertEqual((props["display_name"], props["note"]), ("5 Dock Rd, Calder Bay 01234", "edited later"))

    async def test_ingestion_writes_entity_and_record_vectors_from_one_batched_request(self):
        """Real pgvector rows, a provider that answers in reverse order: each vector lands on its own node."""
        provider = ProviderFixture()
        bindings = DocumentBindings(DOC, {}, "", None)
        entity = self.prefix + "org"
        bindings.resolved["a"] = ResolvedEntity(entity, "Organization", "Synthetic Org", "A supplier")
        bindings.resolved["b"] = bindings.resolved["a"]  # one node bound under two names: one row
        token = pipeline._document_bindings.set(bindings)
        try:
            policy = await self.attach("InsurancePolicy", POLICY)
            twin = await self.attach("InsurancePolicy", POLICY)  # same display name, its own node
            lab = await self.attach("MedicalResult", LAB)
        finally:
            pipeline._document_bindings.reset(token)
        with patch.object(self.store.openai, "embeddings", provider):
            await pipeline._store_entity_embeddings(DOC, bindings)
        self.assertEqual([len(r) for r in provider.requests], [4])
        async with self.store.pool.acquire() as conn:
            rows = {r["entity_uuid"]: r for r in await conn.fetch(
                "SELECT entity_uuid, entity_name, entity_type, content, embedding::text AS vector FROM entity_embeddings "
                "WHERE starts_with(entity_uuid, $1)", self.prefix)}
        self.assertEqual(set(rows), {entity, policy, twin, lab})
        self.assertEqual({u: rows[u]["entity_name"] for u in (policy, twin, lab)},
                         {policy: "Policy KT-9030 · Auto", twin: "Policy KT-9030 · Auto", lab: "LDL cholesterol 131 mg/dL"})
        for uuid in (entity, policy, lab):
            row = rows[uuid]
            expected = vector_for(entity_embedding_text(row["entity_name"], row["entity_type"], row["content"]))
            stored = [float(x) for x in row["vector"].strip("[]").split(",")]
            self.assertAlmostEqual(stored[0], expected[0], places=5)
            self.assertAlmostEqual(stored[1], expected[1], places=3)

    async def run_document(self, provider, entity):
        """process_document on the real stores; only the model, Paperless and extraction are synthetic."""
        async def resolve(doc_id, node, doc_type, extracted, *, bindings):
            bindings.resolved["org"] = ResolvedEntity(entity, "Organization", "Synthetic Org", "A supplier")
            await pipeline._attach(node, "InsurancePolicy", POLICY, {"source_doc": doc_id})
            await pipeline._attach(node, "MedicalResult", LAB, {"source_doc": doc_id})
        extracted = {"parties": [], "all_entities": [], "confidence": .9, "extraction_coverage": {"status": "complete"}}
        patches = [
            patch.object(self.store.openai, "embeddings", provider),
            patch.object(pipeline.paperless_client, "get_skip_tag_ids", AsyncMock(return_value=set())),
            patch.object(pipeline.paperless_client, "has_any_tag", return_value=False),
            patch.object(pipeline.classifier, "classify", AsyncMock(return_value={"doc_type": "general", "confidence": 1.0})),
            patch.object(pipeline.extractor, "extract", AsyncMock(return_value=extracted)),
            patch.object(pipeline, "_generate_document_summary", AsyncMock(return_value="Synthetic summary")),
            patch.object(pipeline, "_process_extraction", resolve),
            patch.object(pipeline, "_process_implied_relationships", AsyncMock()),
            patch.object(pipeline, "invalidate_on_sync"),
            patch("app.retry.asyncio.sleep", AsyncMock()),
        ]
        for item in patches:
            item.start()
        try:
            return await pipeline.process_document({"id": DOC, "title": "Synthetic", "content": "Short source text."})
        finally:
            for item in reversed(patches):
                item.stop()

    async def ingest_property(self, value):
        """process_document with the real processor and stores; returns its result and the Address nodes."""
        extracted = {"property_address": value, "parties": [], "all_entities": [], "confidence": .9,
                     "extraction_coverage": {"status": "complete"}}
        with patch.object(self.store.openai, "embeddings", ProviderFixture()), \
             patch.object(pipeline.paperless_client, "get_skip_tag_ids", AsyncMock(return_value=set())), \
             patch.object(pipeline.classifier, "classify", AsyncMock(return_value={"doc_type": "property_home", "confidence": 1.0})), \
             patch.object(pipeline.extractor, "extract", AsyncMock(return_value=extracted)), \
             patch.object(pipeline, "_generate_document_summary", AsyncMock(return_value="Synthetic summary")), \
             patch.object(pipeline, "invalidate_on_sync"):
            result = await pipeline.process_document({"id": DOC, "title": "Synthetic", "content": "Short source text."}, force=True)
        async with self.graph.driver.session() as session:
            rows = await session.run("MATCH (:Document {paperless_id: $doc})-[:LOCATED_AT]->(a:Address) RETURN properties(a) AS props", doc=DOC)
            return result, [row["props"] for row in await rows.data()]

    async def test_a_split_on_a_list_address_does_not_break_other_addresses(self):
        result, (address,) = await self.ingest_property(["12 Wharf Rd, Calder Bay 01234"])
        self.assertEqual(result["status"], "processed")
        self.assertEqual((address["full_address"], address["display_name"]), ("12 Wharf Rd, Calder Bay 01234",) * 2)
        resolver = resolver_module.EntityResolver()
        other = await self.graph.create_node("Address", {"full_address": "9 Pier St, Calder Bay 01234"})
        try:
            row = await resolver.record_decision(address["uuid"], other, "split", review_method="entity_review_api")
            self.assertEqual({row["left_identity"]["canonical_name"], row["right_identity"]["canonical_name"]},
                             {"12 Wharf Rd, Calder Bay 01234", "9 Pier St, Calder Bay 01234"})
            # Two unrelated copies of a third address: the gate compares them with the recorded split.
            left = await self.graph.create_node("Address", {"full_address": "14 Larkspur Ct, Springfield, IL 62701"})
            right = await self.graph.create_node("Address", {"full_address": "14 LARKSPUR COURT SPRINGFIELD IL 62701"})
            self.assertEqual((await resolver.auto_merge_check(left, right))["blocker"], "")
        finally:
            async with self.store.pool.acquire() as conn:
                await conn.execute("DELETE FROM entity_review_decisions WHERE starts_with(left_uuid, $1)", self.prefix)

    async def test_a_structured_or_partly_unquoted_address_does_not_fail_the_document(self):
        for value, expected in (({"street": "12 Wharf Rd", "city": "Calder Bay"}, "12 Wharf Rd Calder Bay"),
                                (["12 Wharf Rd", None], "12 Wharf Rd")):
            with self.subTest(value=value):
                result, rows = await self.ingest_property(value)
                self.assertEqual(result["status"], "processed", result)
                self.assertEqual([row["full_address"] for row in rows], [expected])

    async def vector_rows(self):
        async with self.store.pool.acquire() as conn:
            return await conn.fetch("SELECT entity_uuid, entity_name FROM entity_embeddings WHERE starts_with(entity_uuid, $1) "
                                    "OR entity_uuid = ANY($2::text[])", self.prefix, [self.prefix + "org"])

    async def test_a_batch_with_one_component_pgvector_refuses_writes_no_entity_or_record_row_and_a_retry_works(self):
        entity = self.prefix + "org"
        # Valid first row, then 1e39 in the second: the same batch as the real pgvector reproduction on the issue.
        refused = await self.run_document(ProviderFixture(lambda rows: component(1e39, row=len(rows) - 2)(rows) if len(rows) == 3 else rows), entity)
        self.assertEqual(refused, {"doc_id": DOC, "status": "error", "error": "Embedding generation failed"})
        self.assertEqual(await self.vector_rows(), [])  # no entity row, no record row from that batch
        self.assertIsNone(await self.store.get_doc_hash(DOC))  # the document was never marked complete
        retried = await self.run_document(ProviderFixture(), entity)
        self.assertEqual(retried["status"], "processed", retried)
        self.assertEqual(sorted(r["entity_name"] for r in await self.vector_rows()),
                         ["LDL cholesterol 131 mg/dL", "Policy KT-9030 · Auto", "Synthetic Org"])
        self.assertIsNotNone(await self.store.get_doc_hash(DOC))
        async with self.graph.driver.session() as session:  # the failed attempt's record nodes were replaced, not kept
            result = await session.run("MATCH (n) WHERE n.display_name IN ['Policy KT-9030 · Auto', 'LDL cholesterol 131 mg/dL'] "
                                       "AND n.uuid STARTS WITH $prefix RETURN count(n) AS n", prefix=self.prefix)
            self.assertEqual((await result.single())["n"], 2)

    async def test_the_validator_agrees_with_pgvector_on_every_boundary_value(self):
        import math
        async with self.store.pool.acquire() as conn:
            for value in (0, -0.0, 3, 1e-50, 1.5e-45, VECTOR_VALUE_LIMIT, -VECTOR_VALUE_LIMIT, math.nextafter(VECTOR_VALUE_LIMIT, math.inf),
                          -math.nextafter(VECTOR_VALUE_LIMIT, math.inf), 3.4028236e38, 1e39, float("nan"), float("inf"), float("-inf")):
                try:
                    await conn.fetchval("SELECT $1::text::vector", str([value, 1.0]))
                    stored = True
                except asyncpg.PostgresError:
                    stored = False
                self.assertEqual(is_vector_value_list([value, 1.0]), stored, repr(value))

    async def test_embedding_backfill_embeds_records_and_a_second_run_inserts_none(self):
        policy = await self.graph.create_node("InsurancePolicy", POLICY)
        lab = await self.graph.create_node("MedicalResult", LAB)
        address = await self.graph.create_node("Address", {"full_address": "12 Wharf Rd, Calder Bay 01234"})
        empty = await self.graph.create_node("Contract", {"type": ""})
        dry = await backfill_entity_embeddings(self.store, self.graph.driver, batch_size=2)
        self.assertEqual(dry["inserted"], 0)
        self.assertIsNone(await self.vector(policy))
        applied = await backfill_entity_embeddings(self.store, self.graph.driver, apply=True, batch_size=2)
        self.assertEqual((applied["missing"], applied["inserted"]), (dry["missing"], dry["missing"]))
        self.assertGreaterEqual(applied["inserted"], 3)
        row = await self.vector(lab)
        self.assertEqual((row["entity_name"], row["entity_type"]), ("LDL cholesterol 131 mg/dL", "MedicalResult"))
        self.assertIn("reference range: <100", row["content"])
        self.assertEqual((await self.vector(address))["entity_name"], "12 Wharf Rd, Calder Bay 01234")
        self.assertIsNone(await self.vector(empty))
        again = await backfill_entity_embeddings(self.store, self.graph.driver, apply=True, batch_size=2)
        self.assertEqual((again["missing"], again["inserted"]), (0, 0))


if __name__ == "__main__":
    unittest.main()
