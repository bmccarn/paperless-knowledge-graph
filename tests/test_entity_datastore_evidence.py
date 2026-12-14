"""Entity evidence/review contracts across real, disposable Neo4j and PostgreSQL.

No live app startup, model calls, production documents, or production credentials.
"""
import asyncio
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
from app.embeddings import EmbeddingsStore, INIT_SQL
from app.entity_policy import human_alias_record, trusted_aliases
from app.graph import GraphStore


@unittest.skipUnless(os.environ.get("STORAGE_TEST_DSN") and os.environ.get("NEO4J_TEST_BOLT"),
                     "Set both disposable localhost PostgreSQL and Neo4j test URLs")
class EntityDatastoreEvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.prefix = f"entity-evidence-{uuid.uuid4()}-"
        self.store = EmbeddingsStore()
        dsn = local_url("STORAGE_TEST_DSN")
        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public; CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            await connection.execute("CREATE SCHEMA IF NOT EXISTS entity_evidence_test")
        finally:
            await connection.close()
        self.store.pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2,
            server_settings={"search_path": "entity_evidence_test,public"})
        async with self.store.pool.acquire() as conn:
            await conn.execute(INIT_SQL)
            await conn.execute("TRUNCATE entity_review_decisions, entity_merge_journal")
        self.graph = GraphStore()
        self.graph.review_store = self.store
        self.graph.new_uuid = lambda: self.prefix + str(uuid.uuid4())
        self.graph.driver = AsyncGraphDatabase.driver(local_url("NEO4J_TEST_BOLT"), auth=None)
        self.resolver = module.EntityResolver()
        self.patches = [patch.object(self.store, "generate_embedding", AsyncMock(return_value=[.01] + [0.] * 3071)),
                        patch.object(self.store, "generate_embeddings",
                                     AsyncMock(side_effect=lambda texts: [[.01] + [0.] * 3071 for _ in texts])),
                        patch.object(module, "graph_store", self.graph),
                        patch.object(module, "embeddings_store", self.store)]
        for item in self.patches:
            item.start()
        self.addCleanup(lambda: [item.stop() for item in reversed(self.patches)])

    async def asyncTearDown(self):
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix OR n.paperless_id IN [991711,991712] DETACH DELETE n", prefix=self.prefix)
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM entity_embeddings WHERE starts_with(entity_uuid, $1)", self.prefix)
        await self.graph.driver.close()
        await self.store.close()

    async def seed(self, suffix, name, kind="Person", docs=None, **properties):
        node_uuid = self.prefix + suffix
        async with self.graph.driver.session() as session:
            await session.run(f"CREATE (n:{kind}) SET n=$props",
                props={"uuid": node_uuid, "name": name, "entity_type": kind, "source_doc_ids": docs or [], **properties})
        return node_uuid

    async def test_public_ingestion_preserves_review_alias_and_vector_contract_across_sources(self):
        from tests.test_review_identity_admission import SOURCE, NAMES
        await self._check_public_alias_ingestion(SOURCE, NAMES)

    async def test_public_ingestion_persists_markdown_acronym_alias_on_repeat(self):
        await self._check_public_alias_ingestion(
            "**Network Entity Systems (NES)** signed.", ("Network Entity Systems", "NES"))

    async def _check_public_alias_ingestion(self, source, names):
        from app import pipeline
        from app.extractor import EntityExtractor
        from app.paperless import PaperlessClient
        from tests.test_review_identity_admission import alias_client
        from tests.test_ingestion import PaperlessFixture, ClassifierFixture, document
        canonical = await self.seed("canonical", names[0], "Organization", [991712])
        await self.graph.create_document_node(991712, "Synthetic retained source", "general", "2026-09-07", "synthetic")
        await self.graph.create_relationship("991712", "Document", canonical, "Organization", "MENTIONS", {"source_doc": 991712})
        original = await self.graph.get_node(canonical)
        doc = document(991711, source)
        def uppercase(rows):
            return [{**row, "name": row["name"].upper()} for row in rows]
        extractor = EntityExtractor(alias_client(uppercase, source=source, names=names))
        with patch.object(pipeline, "paperless_client", PaperlessFixture([doc])), \
                patch.object(pipeline, "classifier", ClassifierFixture()), \
                patch.object(pipeline, "extractor", extractor), \
                patch.object(pipeline, "graph_store", self.graph), \
                patch.object(pipeline, "embeddings_store", self.store), \
                patch.object(pipeline, "entity_resolver", self.resolver), \
                patch.object(pipeline, "_generate_document_summary", AsyncMock(return_value="")), \
                patch.object(self.store, "generate_embedding", AsyncMock(return_value=[.01] + [0.] * 3071)):
            for _ in range(2):
                result = await pipeline.process_document(doc, force=True)
                self.assertEqual(result["status"], "processed", result)
                persisted = await self.graph.get_node(canonical)
                props = persisted["properties"]
                self.assertEqual(len(trusted_aliases(props, "Organization", 991711, source)), 1)
                self.assertEqual(set(props["source_doc_ids"]), {991711, 991712})
                old_edges = [e for e in original["relationships"] if e.get("neighbor_props", {}).get("paperless_id") == 991712]
                retained = [e for e in persisted["relationships"] if e.get("neighbor_props", {}).get("paperless_id") == 991712]
                self.assertEqual(retained, old_edges)
                self.assertEqual((await self.store.get_ingestion_fingerprints([991711]))[991711], PaperlessClient.ingestion_fingerprint(doc))
            self.assertEqual((await pipeline.process_document(doc))["status"], "skipped")

    async def test_post_sync_steward_preserves_legacy_suggestion_history(self):
        from app import entity_steward as steward_module
        left = await self.seed("steward-left", "Cobalt Tools", "Organization", [991711])
        right = await self.seed("steward-right", "Cobalt Tools", "Organization", [991712])
        original = await self.store.add_entity_review_decision(left, right, "suggest_merge", "original legacy note")
        native_candidates = self.graph.get_entity_review_candidates

        async def scoped_candidates(ignored, limit):
            candidates = await native_candidates(ignored, limit=200)
            return [c for c in candidates if c["left"]["uuid"].startswith(self.prefix)
                    and c["right"]["uuid"].startswith(self.prefix)][:limit]

        agent = AsyncMock(return_value={"recommendation": "merge", "confidence": .99, "risk": "low"})
        with patch.object(steward_module, "graph_store", self.graph), \
                patch.object(steward_module, "embeddings_store", self.store), \
                patch.object(self.graph, "get_entity_review_candidates", scoped_candidates), \
                patch.object(steward_module.strands_orchestrator, "review_entity_candidate", agent):
            for _ in range(2):
                report = await steward_module.EntitySteward().run_once(reason="post-sync")
                self.assertEqual(report["reviewed_count"], 0)
        self.assertEqual(await self.store.get_entity_review_decisions(), [original])
        agent.assert_not_awaited()
        self.assertIsNotNone(await self.graph.get_node(left))
        self.assertIsNotNone(await self.graph.get_node(right))

    async def test_mixed_nineteen_vetoes_hydrate_quarantine_and_preserve_exact_history(self):
        pairs = []
        for index in range(19):
            left, right = self.prefix + f"z-left-{index}", self.prefix + f"a-right-{index}"
            pairs.append((left, right))
            if index < 17:
                suffix = f"z-left-{index}" if index % 2 else f"a-right-{index}"
                await self.seed(suffix, f"Synthetic identity {index}", docs=[100+index])
        async with self.store.pool.acquire() as conn:
            await conn.executemany("INSERT INTO entity_review_decisions(left_uuid,right_uuid,decision,note) VALUES($1,$2,'split','original decision')", pairs)
            original = [dict(row) for row in await conn.fetch("SELECT * FROM entity_review_decisions ORDER BY id")]
        report = await self.resolver.hydrate_review_identities()
        self.assertEqual(report["hydrated"], 17)
        self.assertEqual(len(report["unresolved"]), 19)
        second = await self.resolver.hydrate_review_identities()
        self.assertEqual(second["hydrated"], 0)
        self.assertEqual(len(second["unresolved"]), 19)
        rows = sorted(await self.store.get_entity_review_decisions(), key=lambda row: row["id"])
        self.assertEqual(len(rows), 19)
        for index, (before, after) in enumerate(zip(original, rows)):
            for field in ("id", "left_uuid", "right_uuid", "decision", "note", "created_at", "provenance", "review_method", "review_id"):
                self.assertEqual(before[field], after[field])
            self.assertEqual(after["identity_status"], "unresolved_legacy")
            self.assertEqual(sum(bool(after.get(f"{side}_identity")) for side in ("left", "right")), 1 if index < 17 else 0)
        live_side = pairs[0][1]
        other = await self.seed("new-other", "Synthetic identity 0", docs=[501])
        with self.assertRaises(module.EntityMergeProhibited):
            await self.resolver.merge_entities(live_side, other, review_method="entity_review_api")
        self.assertIsNotNone(await self.graph.get_node(live_side))
        self.assertIsNotNone(await self.graph.get_node(other))
        # All seventeen surviving legacy anchors remain after real orphan
        # cleanup, not just after snapshot hydration. Both-missing rows stay.
        await self.graph.create_document_node(991711, "Synthetic legacy support", "test", "2026-09-06", "synthetic")
        surviving = []
        for index, pair in enumerate(pairs[:17]):
            known = pair[0] if index % 2 else pair[1]
            surviving.append(known)
            await self.graph.create_relationship("991711", "Document", known, "Person", "MENTIONS", {"source_doc": 991711})
        await self.graph.delete_document_graph(991711)
        await self.graph.delete_document_graph(991711)
        for known in surviving:
            props = (await self.graph.get_node(known))["properties"]
            self.assertTrue(props["review_anchor"])
        after_cleanup = sorted(await self.store.get_entity_review_decisions(), key=lambda row: row["id"])
        self.assertEqual(after_cleanup, rows)

    async def test_narrowed_candidate_read_keeps_every_node_that_can_match(self):
        """Resolution reads only some nodes of a label. That is exact when the read is a superset of the matches."""
        from app.entity_policy import human_alias_record, name_key
        spellings = {
            "Person": ["Jane Doe", "Doe, Jane", "Dr. Jane Doe", "JANE  DOE", "Jane Doe Jr.", "Doe, Jane Jr.", "J. R. Smith",
                       "J.R. Smith", "Zoë Müller", "Zoe Müller", "Straße Müller", "Strasse Müller", "O’Brien Jane",
                       "O'Brien Jane", "Mary-Anne Smith", "MARY-ANNE SMITH", "Li Wu", "Jane\tDoe", "Katherine Brown",
                       "Kate Brown", "Bob Roe", "Böb Roe", "Robert Roe"],
            "Organization": ["Example, Inc.", "Example Incorporated", "Example Inc", "EXAMPLE INC.", "A B C Corp", "ABC Corp",
                             "A.B.C. Corp", "Acme Limited Liability Company", "Acme LLC", "Acme, Limited", "Acme Ltd",
                             "Example Corporation", "Example Corp.", "Network Entity Systems", "NES"]}
        for kind, names in spellings.items():
            for index, name in enumerate(names):
                await self.seed(f"{kind}-{index}", name, kind, [index])
        # A record holds a non-ASCII alias as a JSON escape, and the node name shares no word with the alias.
        for suffix, canonical, alias in (("roe", "Robert Roe", "Bob Roe"), ("accent", "Ada Gray", "Straße")):
            record = human_alias_record(canonical, alias, "Person", "review-alias", review_method="entity_review_api")
            await self.seed(suffix, canonical, "Person", [1], alias_records=[json.dumps(record, sort_keys=True)], aliases=[alias])
        await self.seed("revoked", "Crystal Research", "Person", [1], alias_records=[json.dumps(
            {"alias": "Quartz Labs", "canonical_name": "Crystal Research", "type": "Person", "status": "revoked"})])
        await self.seed("isolated", "Unrelated Name", "Person", [7], resolution_status="isolated", isolated_source_key="key-1")
        for suffix, name, extra in (("int", 5, {}), ("list", ["Jane Doe"], {}), ("text-records", "Jane Doe", {"alias_records": "oops"}),
                                    ("number-records", "Jane Doe", {"alias_records": [1, 2]})):
            await self.seed(f"malformed-{suffix}", name, "Person", [1], **extra)
        decisions = [{"decision": "merged", "provenance": "human_review", "identity_status": "active", "review_id": "r",
                      "review_method": "entity_review_api",
                      "left_identity": {"type": "Person", "canonical_name": "Katherine Brown"},
                      "right_identity": {"type": "Person", "canonical_name": "Kate Brown"}}]
        resolver, narrowed_smaller = module.EntityResolver(), 0
        for kind, names in spellings.items():
            full = [c for c in await self.graph.get_entities_by_type(kind) if c["uuid"].startswith(self.prefix)]
            self.assertTrue(full)
            for name in names + ["Unrelated Name", "Quartz Labs", "Strasse"]:
                expansions = ["Network Entity Systems"] if name == "NES" else []
                tokens = resolver._candidate_tokens(name, kind, expansions, None, decisions)
                found = {c["uuid"] for c in await self.graph.get_entity_candidates(kind, tokens, "key-1")
                         if c["uuid"].startswith(self.prefix)}
                expected = {c["uuid"] for c in full if isinstance(c.get("name"), str) and (
                    resolver._match(name, kind, 11, "", c, decisions, [], False, "")[0]
                    or any(name_key(c["name"], kind) == name_key(x, kind) for x in [name, *expansions]))}
                self.assertLessEqual(expected, found, f"{kind} {name!r} lost a node that can match it")
                self.assertTrue({c["uuid"] for c in full if "revoked" in json.dumps(c.get("alias_records"))
                                 or c.get("isolated_source_key") == "key-1"} <= found, name)
                narrowed_smaller += len(found) < len(full)
        # Plain names do narrow the read; a node that is not plain ASCII or has odd property types stays in it.
        self.assertGreater(narrowed_smaller, 10)
        plain = {c["uuid"] for c in await self.graph.get_entity_candidates("Person", ["jane"], "none")}
        self.assertTrue({self.prefix + "malformed-int", self.prefix + "malformed-list", self.prefix + "malformed-text-records",
                         self.prefix + "malformed-number-records", self.prefix + "Person-8", self.prefix + "Person-17"} <= plain)
        self.assertNotIn(self.prefix + "Person-6", plain)  # "J. R. Smith" holds no "jane"

    async def test_quarantine_cleanup_new_uuid_blocks_durable_positive_replay(self):
        from app.entity_decisions import entity_identity
        from app.entity_policy import RESOLUTION_POLICY
        canonical, alias = "Quartz Laboratories", "Quartz Labs"
        old = await self.seed("old", canonical, "Organization", [991711])
        old_identity = entity_identity(await self.graph.get_node(old))
        alias_identity = {"type": "Organization", "canonical_name": alias, "names": [alias.casefold()]}
        positive = await self.store.add_entity_review_decision(old, self.prefix + "historic-duplicate", "merged", "historical approval",
            left_identity=old_identity, right_identity=alias_identity, provenance="human_review",
            identity_status="active", review_id="historic-review", review_method="entity_review_api")
        # Simulate the existing repair surface's node-local legacy tombstone:
        # cleanup itself must promote it before deleting this graph UUID.
        tombstone = {"alias": alias, "type": "Organization", "status": "quarantined", "policy": "old-policy"}
        async with self.graph.driver.session() as session:
            await session.run("MATCH(n {uuid:$uuid}) SET n.alias_records=$records", uuid=old,
                              records=[json.dumps(tombstone)])
        await self.graph.create_document_node(991711, "Synthetic source", "test", "2026-09-06", "synthetic")
        await self.graph.create_relationship("991711", "Document", old, "Organization", "MENTIONS", {"source_doc":991711})
        with patch.object(self.store, "preserve_alias_revocations", AsyncMock(side_effect=ConnectionError("synthetic ledger unavailable"))):
            with self.assertRaises(ConnectionError):
                await self.graph.delete_document_graph(991711)
        retained = await self.graph.get_node(old)
        self.assertTrue(any(edge.get("neighbor_props", {}).get("paperless_id") == 991711 for edge in retained["relationships"]))
        await self.graph.delete_document_graph(991711)
        self.assertIsNone(await self.graph.get_node(old))
        rows = await self.store.get_entity_review_decisions()
        self.assertEqual(next(row for row in rows if row["id"] == positive["id"]), positive)
        revocation = next(row for row in rows if row["decision"] == "alias_revoked")
        for generation in range(3):
            with self.subTest(generation=generation):
                current = await self.seed(f"recreated-{generation}", canonical, "Organization", [991711],
                                          resolution_policy=f"{RESOLUTION_POLICY}-future-{generation}")
                await self.graph.add_entity_alias_record(current, human_alias_record(canonical, "Crystal Research", "Organization",
                    f"independent-{generation}", review_method="entity_review_api"))
                source = f"{alias} listed in synthetic revision {generation}."
                bound = await self.resolver.resolve(alias, "Organization", 991711, source=source)
                self.assertNotEqual(bound, current)
                self.assertEqual(await self.resolver.resolve("Crystal Research", "Organization", 991711), current)
                # A later ordinary positive review cannot silently supersede the
                # quarantine. There is deliberately no last-write-wins rule.
                await self.store.add_entity_review_decision(current, self.prefix + f"alias-{generation}", "merged", "ordinary later review",
                    left_identity=entity_identity(await self.graph.get_node(current)), right_identity=alias_identity,
                    provenance="human_review", identity_status="active", review_id=f"later-{generation}", review_method="entity_review_api")
                self.assertNotEqual(await self.resolver.resolve(alias, "Organization", 991712, source=source + " Changed."), current)
                # Repeated repairs are idempotent even with changed source and
                # node policy; the original revocation's history does not move.
                await self.graph.add_entity_alias_record(current, tombstone)
                await self.graph.add_entity_alias_record(current, tombstone)
                await self.graph.create_document_node(991711, "Synthetic revised source", "test", "2026-09-06", "synthetic")
                await self.graph.create_relationship("991711", "Document", current, "Organization", "MENTIONS", {"source_doc":991711})
                await self.graph.delete_document_graph(991711)
                await self.graph.delete_document_graph(991711)
                self.assertIsNone(await self.graph.get_node(current))
                rows = await self.store.get_entity_review_decisions()
                negatives = [row for row in rows if row["decision"] == "alias_revoked"]
                self.assertEqual(negatives, [revocation])
                self.assertEqual(next(row for row in rows if row["id"] == positive["id"]), positive)

    async def test_partial_legacy_veto_reuses_persisted_isolated_source_binding(self):
        from app.entity_decisions import entity_identity
        protected = await self.seed("protected", "Restricted Labs", "Organization", [991712])
        await self.store.add_entity_review_decision(protected, self.prefix + "missing", "split", "original",
            left_identity=entity_identity(await self.graph.get_node(protected)), identity_status="unresolved_legacy")
        results = [await self.resolver.resolve(name, "Organization", 991711, source="Restricted Labs signed.")
                   for name in ("Restricted Labs", "RESTRICTED LABS", "restricted labs")]
        self.assertEqual(len(set(results)), 1)
        self.assertNotEqual(results[0], protected)
        persisted = (await self.graph.get_node(results[0]))["properties"]
        self.assertEqual(persisted["resolution_status"], "isolated")
        self.assertTrue(persisted["isolated_source_key"])
        restarted = module.EntityResolver()
        self.assertEqual(await restarted.resolve("Restricted Labs", "Organization", 991711, source="Restricted Labs signed."), results[0])
        self.assertNotEqual(await restarted.resolve("Restricted Labs", "Organization", 991712, source="Restricted Labs signed."), results[0])
        with self.assertRaises(module.EntityMergeProhibited):
            await restarted.merge_entities(protected, results[0], review_method="entity_review_api")

    async def test_legacy_and_quarantined_aliases_cannot_become_trusted_during_real_merge(self):
        keep = await self.seed("keep", "Alice Example", aliases=["Legacy Alias"])
        remove = await self.seed("remove", "Alice Smyth", aliases=["Other Poison"])
        async with self.store.pool.acquire() as conn:
            await conn.execute("INSERT INTO entity_review_decisions(left_uuid,right_uuid,decision,note,left_identity,right_identity) VALUES($1,$2,'merged','',$3::jsonb,$4::jsonb)",
                keep, remove, json.dumps({"type": "Person", "canonical_name": "Alice Example"}),
                json.dumps({"type": "Person", "canonical_name": "Legacy Alias"}))
        self.assertEqual(trusted_aliases((await self.graph.get_node(keep))["properties"], "Person", 11, ""), [])
        with self.assertRaisesRegex(ValueError, "Explicit review origin"):
            await self.resolver.merge_entities(keep, remove)
        await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")
        props = (await self.graph.get_node(keep))["properties"]
        self.assertEqual(set(props["aliases"]), {"Legacy Alias", "Other Poison", "Alice Smyth"})
        self.assertEqual(trusted_aliases(props, "Person", 11, ""), ["Alice Smyth"])
        reviewed = (await self.store.get_entity_review_decisions())[0]
        self.assertEqual(reviewed["review_method"], "entity_review_api")
        self.assertEqual(json.loads(props["alias_records"][-1])["review_id"], reviewed["review_id"])
        await self.graph.add_entity_alias_record(keep, {"alias": "Alice Smyth", "type": "Person", "status": "quarantined"})
        self.assertEqual(trusted_aliases((await self.graph.get_node(keep))["properties"], "Person", 11, ""), [])
        # The repair tombstone must also block decision-pair replay, not just
        # the alias reader. Preseed a legitimate same-name node to avoid orphan fixtures.
        alternate = await self.seed("alternate", "Alice Smyth", docs=[22])
        self.assertEqual(await self.resolver.resolve_person("Alice Smyth", 22), alternate)

    async def test_concurrent_idempotent_alias_and_source_updates_preserve_all_records(self):
        keep = await self.seed("keep", "Alice Example")
        records = [human_alias_record("Alice Example", f"Reviewed Alias {index}", "Person", f"review-{index}", review_method="entity_review_api") for index in range(4)]
        await asyncio.gather(*(self.graph.add_entity_alias_record(keep, record) for record in records * 2))
        await asyncio.gather(*(self.graph.record_entity_source(keep, index) for index in [11, 22, 33, 44] * 2))
        props = (await self.graph.get_node(keep))["properties"]
        self.assertEqual(len(props["alias_records"]), 4)
        self.assertEqual(set(props["aliases"]), {record["alias"] for record in records})
        self.assertEqual(sorted(props["source_doc_ids"]), [11, 22, 33, 44])
        resolved = await asyncio.gather(*(self.resolver.resolve_person("Alice Example", 55) for _ in range(8)))
        self.assertEqual(set(resolved), {keep})
        self.assertEqual(sorted((await self.graph.get_node(keep))["properties"]["source_doc_ids"]), [11,22,33,44,55])

    async def test_source_replacement_preserves_other_document_support_and_restores_valid_same_doc_link(self):
        good = await self.seed("org", "Network Entity Systems", "Organization", [991711,991712], aliases=["Old Alias"])
        bad = await self.seed("condition", "NES", "Condition", [991711,991712])
        for doc_id in (991711, 991712):
            await self.graph.create_document_node(doc_id, "Synthetic source", "test", "2026-09-06", "synthetic")
            for target, kind in ((good,"Organization"), (bad,"Condition")):
                await self.graph.create_relationship(str(doc_id), "Document", target, kind, "MENTIONS", {"source_doc": doc_id})
        await asyncio.gather(*(self.graph.create_relationship(good, "Organization", bad, "Condition", "RELATED_TO", {"source_doc": doc_id}) for doc_id in [991711,991712]*2))
        before_good = await self.graph.get_node(good)
        before_bad = await self.graph.get_node(bad)
        # This is the existing document replacement primitive, NOT an automatic
        # repair verdict. Restore only the parent-adjudicated valid test link.
        await self.graph.delete_document_graph(991711)
        await self.graph.delete_document_graph(991711)
        for target in (good, bad):
            props = (await self.graph.get_node(target))["properties"]
            self.assertEqual(props["source_doc_ids"], [991712])
        await self.graph.create_document_node(991711, "Synthetic source corrected", "test", "2026-09-06", "synthetic")
        await self.graph.create_relationship("991711", "Document", good, "Organization", "MENTIONS", {"source_doc":991711})
        await self.graph.record_entity_source(good,991711)
        after_good, after_bad = await self.graph.get_node(good), await self.graph.get_node(bad)
        self.assertEqual(after_good["properties"]["aliases"], before_good["properties"]["aliases"])
        for before, after in ((before_good,after_good), (before_bad,after_bad)):
            old_support = [edge for edge in before["relationships"] if (edge.get("neighbor_props") or {}).get("paperless_id") == 991712]
            new_support = [edge for edge in after["relationships"] if (edge.get("neighbor_props") or {}).get("paperless_id") == 991712]
            self.assertEqual(new_support, old_support)
        self.assertEqual(after_good["properties"]["source_doc_ids"], [991712,991711])
        self.assertEqual(after_bad["properties"]["source_doc_ids"], [991712])
        edge = next(edge for edge in after_good["relationships"] if edge["rel_type"] == "RELATED_TO")
        self.assertEqual(edge["rel_props"]["source_doc_ids"], [991712])

    async def entity_rows(self, entity_uuid, name):
        """Rows either entity search returns for this UUID."""
        with patch.object(self.store, "generate_embedding", AsyncMock(return_value=[.01] + [0.] * 3071)):
            rows = await self.store.entity_vector_search(name, limit=100000)
        rows += await self.store.entity_keyword_search(name, limit=100000)
        return [row for row in rows if row["entity_uuid"] == entity_uuid]

    async def seed_embedding(self, entity_uuid, name):
        with patch.object(self.store, "generate_embedding", AsyncMock(return_value=[.01] + [0.] * 3071)):
            await self.store.store_entity_embedding(entity_uuid, name, "Organization", f"{name} | organization")

    async def doc_entities(self, doc_id):
        async with self.graph.driver.session() as session:
            result = await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix AND $doc IN n.source_doc_ids "
                                       "RETURN n.uuid AS uuid, n.name AS name", prefix=self.prefix, doc=doc_id)
            return {row["uuid"]: row["name"] for row in await result.data()}

    async def test_reindex_and_purge_delete_entity_embeddings_of_removed_entities(self):
        from app import pipeline
        from app.extractor import EntityExtractor
        from tests.test_review_identity_admission import SOURCE, alias_client
        from tests.test_ingestion import PaperlessFixture, ClassifierFixture, document
        shared = await self.seed("shared", "Shared Holdings", "Organization", [991711, 991712])
        await self.seed_embedding(shared, "Shared Holdings")
        for doc_id in (991711, 991712):
            await self.graph.create_document_node(doc_id, "Synthetic source", "test", "2026-09-06", "synthetic")
            await self.graph.create_relationship(str(doc_id), "Document", shared, "Organization", "MENTIONS", {"source_doc": doc_id})
        doc = document(991711, SOURCE)
        with patch.object(pipeline, "paperless_client", PaperlessFixture([doc])), \
                patch.object(pipeline, "classifier", ClassifierFixture()), \
                patch.object(pipeline, "extractor", EntityExtractor(alias_client())), \
                patch.object(pipeline, "graph_store", self.graph), \
                patch.object(pipeline, "embeddings_store", self.store), \
                patch.object(pipeline, "entity_resolver", self.resolver), \
                patch.object(pipeline, "_generate_document_summary", AsyncMock(return_value="")), \
                patch.object(self.store, "generate_embedding", AsyncMock(return_value=[.01] + [0.] * 3071)):
            self.assertEqual((await pipeline.process_document(doc, force=True))["status"], "processed")
            first = await self.doc_entities(991711)
            first.pop(shared, None)
            self.assertTrue(first)
            for entity_uuid, name in first.items():
                self.assertTrue(await self.entity_rows(entity_uuid, name))
            self.assertEqual((await pipeline.process_document(doc, force=True))["status"], "processed")
            second = await self.doc_entities(991711)
            second.pop(shared, None)
            self.assertTrue(second)
            self.assertFalse(set(first) & set(second))
            for entity_uuid, name in first.items():
                self.assertEqual(await self.entity_rows(entity_uuid, name), [])
            for entity_uuid, name in second.items():
                self.assertTrue(await self.entity_rows(entity_uuid, name))
            await pipeline.purge_document_index(991711)
        for entity_uuid, name in second.items():
            self.assertIsNone(await self.graph.get_node(entity_uuid))
            self.assertEqual(await self.entity_rows(entity_uuid, name), [])
        self.assertIsNotNone(await self.graph.get_node(shared))
        self.assertEqual(await self.entity_rows(shared, "Shared Holdings"), [])  # its row may hold text of the purged document

    async def test_merge_deletes_duplicate_entity_embedding_only(self):
        keep = await self.seed("merge-keep", "Juniper Logistics", "Organization", [991711])
        remove = await self.seed("merge-remove", "Juniper Logistic", "Organization", [991712])
        for entity_uuid, name in ((keep, "Juniper Logistics"), (remove, "Juniper Logistic")):
            await self.seed_embedding(entity_uuid, name)
        await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")
        self.assertIsNone(await self.graph.get_node(remove))
        self.assertEqual(await self.entity_rows(remove, "Juniper Logistic"), [])
        self.assertTrue(await self.entity_rows(keep, "Juniper Logistics"))

    async def test_unmerge_restores_the_duplicate_and_its_entity_embedding(self):
        import httpx
        from neo4j import AsyncSession
        from app import main
        keep = await self.seed("unmerge-keep", "Juniper Logistics", "Organization", [991711])
        remove = await self.seed("unmerge-remove", "Juniper Logistic", "Organization", [991712])
        await self.graph.create_relationship(remove, "Organization", keep, "Organization", "PARTNERS_WITH", {"source_doc": 991712})
        for entity_uuid, name in ((keep, "Juniper Logistics"), (remove, "Juniper Logistic")):
            await self.seed_embedding(entity_uuid, name)
        await self.support(remove, "Juniper Logistic", 991712)
        async def vector(entity_uuid):
            async with self.store.pool.acquire() as conn:
                return await conn.fetchval("SELECT embedding::text FROM entity_embeddings WHERE entity_uuid = $1", entity_uuid)
        real = AsyncSession.execute_write
        async def retried(session, work, *args, **kwargs):
            # The first attempt deletes the vector row in PG, then its graph commit fails.
            async def fail_after_work(tx):
                await work(tx)
                raise RuntimeError("synthetic commit failure")
            with self.assertRaises(RuntimeError):
                await real(session, fail_after_work)
            return await real(session, work, *args, **kwargs)
        with patch.object(AsyncSession, "execute_write", retried):
            merge_id = (await self.resolver.merge_entities(keep, remove, review_method="entity_review_api"))["merge_id"]
        self.assertIsNone(await vector(remove))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
            with patch.object(main, "embeddings_store", self.store):
                listed = (await client.get("/entity-review/merges", params={
                    "since": "2026-01-01T00:00:00Z", "method": "entity_review_api", "status": "applied"})).json()["merges"]
        self.assertEqual([(row["merge_id"], row["primary_name"], row["duplicate_name"], row["edge_count"]) for row in listed],
                         [(merge_id, "Juniper Logistics", "Juniper Logistic", 2)])  # the link and the supporting mention
        self.assertNotIn("before_image", listed[0])
        result = await self.resolver.unmerge_entities(merge_id, "different companies", review_method="entity_review_api")
        self.assertEqual(result["status"], "reverted")
        self.assertEqual((await self.graph.get_node(remove))["properties"]["name"], "Juniper Logistic")
        self.assertTrue(await self.entity_rows(remove, "Juniper Logistic"))
        journal = await self.store.get_merge_journal(merge_id)
        self.assertEqual((journal["status"], journal["reverted_by"], journal["revert_note"]),
                         ("reverted", "entity_review_api", "different companies"))
        self.assertIsNotNone(journal["reverted_at"])
        decisions = {row["decision"]: row for row in await self.store.get_entity_review_decisions()}
        self.assertEqual(decisions["merged"]["identity_status"], "reverted")
        self.assertEqual(decisions["split"]["provenance"], "human_review")
        with self.assertRaises(module.EntityMergeProhibited):
            await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")

    async def test_automatic_merge_of_nameless_addresses_is_journaled_and_undone_with_links(self):
        from app.entity_policy import AUTO_MERGE_REVIEW_METHOD
        keep, remove = self.prefix + "address-a", self.prefix + "address-b"
        async with self.graph.driver.session() as session:
            # Document-owned addresses as ingestion attaches them: no name, the document on the edge.
            await session.run("""UNWIND $rows AS row
                CREATE (d:Document {paperless_id: row.doc})-[:LOCATED_AT {source_doc: row.doc}]->
                       (a:Address {uuid: row.uuid, full_address: row.address})""", rows=[
                {"doc": 991711, "uuid": keep, "address": "14 Larkspur Ct, Springfield, IL 62701"},
                {"doc": 991712, "uuid": remove, "address": "14 LARKSPUR COURT SPRINGFIELD IL 62701"}])
        async def links(entity_uuid):
            async with self.graph.driver.session() as session:
                result = await session.run("MATCH (d:Document)-[r:LOCATED_AT]->(a {uuid: $uuid}) "
                                           "RETURN d.paperless_id AS doc ORDER BY doc", uuid=entity_uuid)
                return [row["doc"] for row in await result.data()]
        self.assertEqual((await self.resolver.auto_merge_check(keep, remove))["blocker"], "")
        with patch.object(module.settings, "entity_steward_auto_merge", "on"):
            merge_id = (await self.resolver.merge_entities(keep, remove, review_method=AUTO_MERGE_REVIEW_METHOD,
                                                           note="{}"))["merge_id"]
        self.assertIsNone(await self.graph.get_node(remove))
        self.assertEqual(await links(keep), [991711, 991712])
        journal = await self.store.get_merge_journal(merge_id)
        self.assertEqual((journal["status"], journal["review_method"]), ("applied", AUTO_MERGE_REVIEW_METHOD))
        result = await self.resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.assertEqual(result["status"], "reverted")
        self.assertEqual((await self.graph.get_node(remove))["properties"],
                         {"uuid": remove, "full_address": "14 LARKSPUR COURT SPRINGFIELD IL 62701",
                          "display_name": "14 LARKSPUR COURT SPRINGFIELD IL 62701"})
        self.assertEqual((await links(keep), await links(remove)), ([991711], [991712]))
        self.assertEqual((await self.resolver.auto_merge_check(keep, remove))["blocker"], "decision_row")

    async def test_failed_entity_embedding_delete_leaves_graph_unchanged(self):
        keep = await self.seed("fail-keep", "Birch Partners", "Organization", [991712])
        remove = await self.seed("fail-remove", "Birch Partner", "Organization", [991711])
        await self.graph.create_document_node(991711, "Synthetic source", "test", "2026-09-06", "synthetic")
        await self.graph.create_relationship("991711", "Document", remove, "Organization", "MENTIONS", {"source_doc": 991711})
        await self.seed_embedding(remove, "Birch Partner")
        before_keep, before_remove = await self.graph.get_node(keep), await self.graph.get_node(remove)
        with patch.object(self.store, "delete_entity_embeddings", AsyncMock(side_effect=ConnectionError("synthetic outage"))):
            with self.assertRaises(ConnectionError):
                await self.graph.merge_entities(keep, remove, merge_id=str(uuid.uuid4()))
            with self.assertRaises(ConnectionError):
                await self.graph.delete_document_graph(991711)
        self.assertEqual(await self.graph.get_node(keep), before_keep)
        self.assertEqual(await self.graph.get_node(remove), before_remove)
        self.assertTrue(await self.entity_rows(remove, "Birch Partner"))
        await self.graph.delete_document_graph(991711)
        self.assertIsNone(await self.graph.get_node(remove))
        self.assertEqual(await self.entity_rows(remove, "Birch Partner"), [])

    async def test_stale_entity_embedding_cleanup_is_dry_run_by_default(self):
        from scripts.delete_stale_entity_embeddings import stale_entity_embeddings
        live = await self.seed("cleanup-live", "Aspen Supply", "Organization", [991711])
        stale = self.prefix + "cleanup-stale"
        for entity_uuid, name in ((live, "Aspen Supply"), (stale, "Aspen Supplies")):
            await self.seed_embedding(entity_uuid, name)
        async with self.store.pool.acquire() as conn:
            for apply in (False, True):
                found = await stale_entity_embeddings(conn, self.graph.driver, apply=apply)
                self.assertEqual([row["entity_uuid"] for row in found if row["entity_uuid"].startswith(self.prefix)], [stale])
                self.assertEqual(bool(await self.entity_rows(stale, "Aspen Supplies")), not apply)
        self.assertTrue(await self.entity_rows(live, "Aspen Supply"))

    async def row(self, entity_uuid):
        async with self.store.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM entity_embeddings WHERE entity_uuid=$1", entity_uuid)
            return dict(row) if row else None

    async def test_resolve_writes_vector_and_repairs_reused_entity(self):
        created = await self.resolver.resolve_organization("Synthetic Supply", 991711)
        self.assertIsNotNone(await self.row(created))
        async with self.store.pool.acquire() as conn:
            await conn.execute("DELETE FROM entity_embeddings WHERE entity_uuid=$1", created)
        self.assertEqual(await self.resolver.resolve_organization("Synthetic Supply", 991711), created)
        self.assertIsNotNone(await self.row(created))

    async def support(self, entity_uuid, name, doc_id=991711, kind="Organization"):
        """A remaining document that quotes the entity's name, as ingestion records it."""
        await self.graph.create_document_node(doc_id, "Synthetic source", "test", "2026-09-06", "synthetic")
        await self.graph.create_relationship(str(doc_id), "Document", entity_uuid, kind, "MENTIONS", {
            "source_doc": doc_id, "evidence_json": json.dumps([{"start": 0, "end": len(name), "quote": name}])})

    async def test_merge_fills_missing_survivor(self):
        keep = await self.seed("missing-keep", "Synthetic Supply", "Organization", [991711])
        remove = await self.seed("missing-remove", "Synthetic Supplies", "Organization", [991712])
        await self.support(keep, "Synthetic Supply")
        await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")
        self.assertIsNotNone(await self.row(keep))
        self.assertIsNone(await self.row(remove))

    async def test_merge_leaves_the_survivor_without_a_row_when_no_document_quotes_its_title(self):
        keep = await self.seed("unquoted-keep", "Synthetic Supply", "Organization", [991711])
        remove = await self.seed("unquoted-remove", "Synthetic Supplies", "Organization", [991712])
        await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")
        self.assertIsNotNone(await self.graph.get_node(keep))
        self.assertIsNone(await self.row(keep))

    async def test_undo_keeps_a_live_row_that_a_document_supports_under_another_spelling(self):
        keep = await self.seed("spelling-keep", "Synthetic Supply Incorporated", "Organization", [991711])
        remove = await self.seed("spelling-remove", "Synthetic Supplies", "Organization", [991712])
        await self.support(keep, "Synthetic Supply Inc.")  # the quote and the indexed name differ from the stored name
        await self.seed_embedding(keep, "Synthetic Supply Inc.")
        merge_id = (await self.resolver.merge_entities(keep, remove, review_method="entity_review_api"))["merge_id"]
        await self.resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.assertEqual((await self.row(keep))["entity_name"], "Synthetic Supply Inc.")

    async def test_undo_rebuilds_a_row_whose_spelling_lost_its_only_support(self):
        keep = await self.seed("lost-keep", "Synthetic Supply Incorporated", "Organization", [991711])
        remove = await self.seed("lost-remove", "Synthetic Supplies", "Organization", [991712])
        await self.support(keep, "Synthetic Supply Incorporated")
        await self.support(remove, "Synthetic Supply Inc.", 991712)  # the only quote of the indexed spelling
        await self.seed_embedding(keep, "Synthetic Supply Inc.")
        merge_id = (await self.resolver.merge_entities(keep, remove, review_method="entity_review_api"))["merge_id"]
        await self.resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.assertEqual((await self.row(keep))["entity_name"], "Synthetic Supply Incorporated")

    async def test_merge_counts_the_duplicates_evidence_for_the_survivors_title(self):
        keep = await self.seed("dup-keep", "Synthetic Supply", "Organization", [991711])
        remove = await self.seed("dup-remove", "Synthetic Supplies", "Organization", [991712])
        await self.support(remove, "Synthetic Supply", 991712)  # only the duplicate's document quotes the survivor's title
        await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")
        self.assertIsNotNone(await self.row(keep))

    async def test_a_failed_merge_leaves_no_row_from_the_duplicates_evidence(self):
        keep = await self.seed("fail-title-keep", "Synthetic Supply", "Organization", [991711])
        remove = await self.seed("fail-title-remove", "Synthetic Supplies", "Organization", [991712])
        await self.support(remove, "Synthetic Supply", 991712)
        with patch.object(self.graph, "merge_entities", AsyncMock(side_effect=ConnectionError("synthetic outage"))):
            with self.assertRaises(ConnectionError):
                await self.resolver.merge_entities(keep, remove, review_method="entity_review_api")
        self.assertIsNone(await self.row(keep))

    async def test_undo_removes_the_survivors_row_when_the_duplicate_held_the_only_evidence(self):
        keep = await self.seed("undo-title-keep", "Synthetic Supply", "Organization", [991711])
        remove = await self.seed("undo-title-remove", "Synthetic Supplies", "Organization", [991712])
        await self.support(remove, "Synthetic Supply", 991712)
        merge_id = (await self.resolver.merge_entities(keep, remove, review_method="entity_review_api"))["merge_id"]
        self.assertIsNotNone(await self.row(keep))
        await self.resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.assertIsNone(await self.row(keep))

    async def test_undo_rebuilds_a_saved_row_from_a_supported_name(self):
        for supported in (True, False):
            with self.subTest(supported=supported):
                keep = await self.seed(f"undo-keep-{supported}", f"Synthetic Supply {supported}", "Organization", [991711])
                remove = await self.seed(f"undo-remove-{supported}", f"Synthetic Supplies {supported}", "Organization", [991712])
                await self.support(keep, f"Synthetic Supply {supported}")
                if supported:
                    await self.support(remove, f"Synthetic Supplies {supported}", 991712)
                await self.store.store_entity_embedding(remove, f"Synthetic Supplies {supported}", "Organization",
                    f"Synthetic Supplies {supported} | organization | private fixture text | from doc 991712")
                merge_id = (await self.resolver.merge_entities(keep, remove, review_method="entity_review_api"))["merge_id"]
                await self.resolver.unmerge_entities(merge_id, review_method="entity_review_api")
                restored = await self.row(remove)
                if supported:
                    self.assertEqual(restored["content"], f"Synthetic Supplies {supported}")  # name only, no saved text
                else:
                    self.assertIsNone(restored)
                self.assertIsNotNone(await self.graph.get_node(remove))

    async def test_backfill_reports_by_label_batches_and_preserves_existing_rows(self):
        from scripts.backfill_entity_embeddings import backfill_entity_embeddings
        keep = await self.seed("backfill-existing", "Synthetic Existing", "Organization", [991711])
        missing = [await self.seed(f"backfill-{i}", f"Synthetic Missing {i}", kind, [991711])
                   for i, kind in enumerate(("Person", "Organization", "DocumentRef"))]
        await self.seed_embedding(keep, "Synthetic Existing")
        for i, (entity_uuid, kind) in enumerate(zip(missing, ("Person", "Organization", "DocumentRef"))):
            await self.support(entity_uuid, f"Synthetic Missing {i}", kind=kind)
        before = await self.row(keep)
        async with self.graph.driver.session() as session:
            # A record node has no name; its fields name it. One with no usable field stays out.
            await session.run("CREATE (:MedicalResult {uuid:$uuid, test_name:'Synthetic test', value:'7', unit:'mg'})", uuid=self.prefix+"record")
            await session.run("CREATE (:Contract {uuid:$uuid, type:'', effective_date:'None'})", uuid=self.prefix+"empty-record")
            await session.run("CREATE (:Document {uuid:$uuid, name:'Synthetic source'})", uuid=self.prefix+"document")
            await session.run("MATCH (n {uuid:$uuid}) SET n:Searchable", uuid=missing[0])
            await session.run("CREATE (:Organization {uuid:$uuid, name:[1,2]})", uuid=self.prefix+"malformed-list")
            await session.run("CREATE (:Organization {uuid:$uuid, name:123})", uuid=self.prefix+"malformed-number")
        model = self.store.generate_embedding
        model.reset_mock()
        report = await backfill_entity_embeddings(self.store, self.graph.driver, batch_size=2)
        self.assertEqual(report["missing"], 4)
        self.assertEqual(report["by_label"], {"DocumentRef": 1, "MedicalResult": 1, "Organization": 1, "Person": 1, "Searchable": 1})
        model.assert_not_awaited()
        self.assertTrue(all([await self.row(u) is None for u in missing]))
        report = await backfill_entity_embeddings(self.store, self.graph.driver, apply=True, batch_size=2)
        self.assertEqual(report["inserted"], 4)
        self.assertEqual(model.await_count, 4)
        record = await self.row(self.prefix + "record")
        self.assertEqual((record["entity_name"], record["entity_type"]), ("Synthetic test 7 mg", "MedicalResult"))
        self.assertIsNone(await self.row(self.prefix + "empty-record"))
        self.assertEqual(await self.row(keep), before)
        model.reset_mock()
        self.assertEqual((await backfill_entity_embeddings(self.store, self.graph.driver, apply=True, batch_size=2))["missing"], 0)
        model.assert_not_awaited()
        self.assertTrue(all([await self.row(u) is not None for u in missing]))

    async def test_missing_only_insert_preserves_a_concurrent_writer(self):
        entity_uuid = await self.seed("racing-vector", "Synthetic Race", "Organization", [991711])
        before = None
        async def insert_concurrent(*args, **kwargs):
            nonlocal before
            async with self.store.pool.acquire() as conn:
                await conn.execute("""INSERT INTO entity_embeddings(entity_uuid, entity_name, content, embedding)
                    VALUES($1, 'Synthetic Concurrent Writer', 'original', $2::vector)""",
                    entity_uuid, str([.01] + [0.] * 3071))
            before = await self.row(entity_uuid)
            return [.02] + [0.] * 3071
        with patch.object(self.store, "generate_rich_embedding", AsyncMock(side_effect=insert_concurrent)):
            self.assertFalse(await self.store.store_entity_embedding(entity_uuid, "Synthetic Race", "Organization", only_missing=True))
        self.assertEqual(await self.row(entity_uuid), before)

    async def test_embedding_failure_is_visible_and_retry_repairs_created_entity(self):
        with patch.object(self.store, "generate_embedding", AsyncMock(return_value=[])):
            with self.assertRaisesRegex(RuntimeError, "no vector"):
                await self.resolver.resolve_organization("Synthetic Retry", 991711)
        nodes = await self.doc_entities(991711)
        self.assertEqual(len(nodes), 1)
        entity_uuid = next(iter(nodes))
        self.assertIsNone(await self.row(entity_uuid))
        self.assertEqual(await self.resolver.resolve_organization("Synthetic Retry", 991711), entity_uuid)
        self.assertIsNotNone(await self.row(entity_uuid))

    async def test_reviewed_group_unions_evidence_and_undo_restores_every_record(self):
        from app.graph import MergeDrift
        from app import main
        keep = await self.seed("current", "Robin Lake", docs=[991711], aliases=["Unverified"])
        former = await self.seed("former", "Robin Vale", docs=[991712])
        middle = await self.seed("initial", "Robin M. Lake", docs=[991712], identity_hints=["E-517"])
        org = await self.seed("employer", "Elm Designs", "Organization")
        ids = [keep, former, middle]
        async with self.graph.driver.session() as session:
            await session.run("""
                MATCH (a:Person {uuid:$a}), (b:Person {uuid:$b}), (c:Person {uuid:$c}), (o:Organization {uuid:$o})
                CREATE (d:Document {paperless_id:991711, title:'Visible'}),
                       (e:Document {paperless_id:991712, title:'Not visible'}),
                       (d)-[:MENTIONS {source_doc:991711}]->(a), (e)-[:MENTIONS {source_doc:991712}]->(b),
                       (a)-[:WORKS_AT {source_doc:991711}]->(o),
                       (b)-[:WORKS_AT {source_doc:991712, inferred:true}]->(o),
                       (o)-[:EMPLOYS {source_doc:991712}]->(c),
                       (b)-[:ALSO_KNOWN_AS {source_doc:991712}]->(c)
            """, a=keep, b=former, c=middle, o=org)
        before = await self.graph.review_image(ids)
        selection = main.IdentitySelection(primary_uuid=keep, duplicate_uuids=ids[1:])
        with patch.object(main, "entity_resolver", self.resolver), patch.object(
                main.paperless_client, "visible_document_ids", AsyncMock(return_value={991711})):
            plan = await main.preview_identity_merge(selection)
        self.assertEqual(plan["documents"], {"991711": {"title": "Visible"}, "991712": {"title": None}})
        self.assertIn("direct_edge", plan["risk_flags"])
        self.assertCountEqual([row["uuid"] for row in plan["records"] if "direct_edge" in row["conflicts"]], [former, middle])
        self.assertNotIn("E-517", json.dumps(plan))
        self.assertEqual(len(plan["links"]), 3)
        works = next(r for r in plan["links"] if r["type"] == "WORKS_AT")
        self.assertEqual(works["documents"], [991711, 991712])
        self.assertEqual((works["name"], works["support_state"]), ("Elm Designs", "mixed"))
        self.assertEqual(next(r for r in plan["links"] if r["type"] == "ALSO_KNOWN_AS")["direction"], "self")
        self.assertEqual(before, await self.graph.review_image(ids))
        with self.assertRaises(MergeDrift):
            await self.resolver.merge_entities(former, keep, additional_uuids=(middle,), expected_version=plan["version"],
                                               review_method="entity_review_api")
        with patch.object(main, "entity_resolver", self.resolver), patch.object(
                main, "invalidate_on_sync_async", AsyncMock()) as invalidate, patch.object(
                main, "_run_entity_steward_task", AsyncMock()) as steward:
            result = await main.merge_identity_group(main.ReviewedSelection(**selection.model_dump(), version=plan["version"]))
            self.assertEqual(result["merged_count"], 2)
            steward.assert_not_awaited()
            invalidate.assert_awaited_once()
        journal = await self.store.list_merge_journal()
        self.assertEqual(len(journal), 1)
        self.assertCountEqual(journal[0]["duplicate_names"], ["Robin Vale", "Robin M. Lake"])
        after = await self.graph.review_image(ids)
        self.assertEqual(len(after["nodes"]), 1)
        merged = after["nodes"][0]["props"]
        self.assertEqual(merged["name"], "Robin Lake")
        self.assertEqual(merged["source_doc_ids"], [991711, 991712])
        self.assertCountEqual(trusted_aliases(merged, "Person", -1, ""), ["Robin M. Lake", "Robin Vale"])
        self.assertEqual(len(after["edges"]), 5)
        with patch.object(self.graph, "record_entity_source", AsyncMock()):
            for name in ("Robin Lake", "Robin Vale", "Vale, Robin"):
                self.assertEqual(await self.resolver.resolve_person(name, 991713), keep, name)
            self.assertEqual(await self.resolver.resolve_person("Robin M Lake", 991713, source="E-517",
                                                                identity_hint="E-517"), keep)
            self.assertNotEqual(await self.resolver.resolve_person("Robin Lake", 991713, source="E-726",
                                                                   identity_hint="E-726"), keep)
        await self.resolver.unmerge_entities(result["merge_id"], review_method="entity_review_api")
        self.assertEqual(await self.graph.review_image(ids), before)
        decisions = await self.store.get_entity_review_decisions()
        self.assertEqual({row["identity_status"] for row in decisions if row["decision"] == "merged"}, {"reverted"})
        self.assertFalse(any(row["decision"] == "split" for row in decisions))
        self.assertIn(middle, [row["uuid"] for row in (await self.resolver.identity_review(keep))["matches"]])
        with patch.object(main, "embeddings_store", self.store), patch.object(
                main.graph_store, "get_entity_review_candidates", AsyncMock(return_value=[])) as candidates:
            self.assertEqual((await main.entity_review_candidates())["ignored_count"], 0)
            candidates.assert_awaited_once_with(set(), limit=50)
        corrected = await self.resolver.preview_merge([keep, middle])
        await self.resolver.merge_entities(keep, middle, expected_version=corrected["version"],
                                           review_method="entity_review_api")
        self.assertEqual({n["props"]["uuid"] for n in (await self.graph.review_image(ids))["nodes"]}, {keep, former})

    async def test_unqualified_spelling_cannot_authorize_another_qualified_spelling(self):
        keep = await self.seed("current", "Robin Lake", identity_hints=["E-517"])
        former = await self.seed("former", "Robin Vale")
        namesake = await self.seed("namesake", "Robin Lake", identity_hints=["E-518"])
        plan = await self.resolver.preview_merge([keep, former])
        await self.resolver.merge_entities(keep, former, expected_version=plan["version"], review_method="entity_review_api")
        self.assertNotIn(await self.resolver.resolve_person("Robin Lake", 991711), {keep, namesake})
        self.assertEqual(await self.resolver.resolve_person("Vale, Robin", 991712), keep)

    async def test_group_preserves_explicit_former_name_when_survivor_has_hints(self):
        keep = await self.seed("primary", "Robin Lake", identity_hints=["E-517"])
        other = await self.seed("other", "Robin Vale", aliases=["Robin Snow"])
        version = (await self.resolver.identity_review(other))["version"]
        await self.resolver.edit_alias(other, version, "confirm", "Robin Pine", "", review_method="entity_review_api")
        plan = await self.resolver.preview_merge([keep, other])
        await self.resolver.merge_entities(keep, other, expected_version=plan["version"], review_method="entity_review_api")
        self.assertEqual(await self.resolver.resolve_person("Pine, Robin", 991711), keep)
        self.assertNotEqual(await self.resolver.resolve_person("Robin Snow", 991712), keep)

    async def test_group_preview_counts_legacy_document_edges_and_uses_first_populated_field(self):
        keep = await self.seed("primary", "Robin Lake", role="")
        first = await self.seed("a", "Robin L Lake", role="Clerk")
        last = await self.seed("b", "Robin Vale", role="Director")
        async with self.graph.driver.session() as session:
            await session.run("""MATCH (p:Person {uuid:$id})
                CREATE (:Document {paperless_id:991711})-[:MENTIONS]->(p)""", id=first)
        plan = await self.resolver.preview_merge([keep, last, first])
        self.assertEqual(list(plan["documents"]), ["991711"])
        self.assertEqual(plan["records"][2]["documents"], [991711])
        self.assertEqual([r["uuid"] for r in plan["records"] if "scalar_clash:role" in r["conflicts"]], [last])
        merged = await self.resolver.merge_entities(keep, last, additional_uuids=(first,),
                                                    expected_version=plan["version"], review_method="entity_review_api")
        self.assertEqual(merged["properties"]["source_doc_ids"], [991711])
        self.assertEqual(merged["properties"]["role"], "Clerk")

    async def test_group_preview_rechecks_every_veto_and_graph_version(self):
        from app.entity_decisions import EntityMergeProhibited
        from app.graph import MergeDrift
        ids = [await self.seed(str(i), f"Test company {i}", "Organization") for i in range(3)]
        plan = await self.resolver.preview_merge(ids)
        await self.graph.record_entity_source(ids[2], 991712)
        with self.assertRaises(MergeDrift):
            await self.resolver.merge_entities(ids[0], ids[1], additional_uuids=(ids[2],),
                                               expected_version=plan["version"], review_method="entity_review_api")
        plan = await self.resolver.preview_merge(ids)
        await self.resolver.record_decision(ids[1], ids[2], "split", review_method="entity_review_api")
        with self.assertRaises(EntityMergeProhibited):
            await self.resolver.merge_entities(ids[0], ids[1], additional_uuids=(ids[2],),
                                               expected_version=plan["version"], review_method="entity_review_api")
        self.assertEqual(len((await self.graph.review_image(ids))["nodes"]), 3)
        self.assertEqual(await self.store.list_merge_journal(), [])

    async def test_group_undo_blocks_drift_before_any_partial_revert(self):
        from app.graph import MergeDrift
        ids = [await self.seed(str(i), f"Test firm {i}", "Organization") for i in range(3)]
        plan = await self.resolver.preview_merge(ids)
        merged = await self.resolver.merge_entities(ids[0], ids[1], additional_uuids=(ids[2],),
                                                    expected_version=plan["version"], review_method="entity_review_api")
        with patch.object(self.graph, "unmerge_entities", AsyncMock(side_effect=MergeDrift("late change"))):
            with self.assertRaises(MergeDrift):
                await self.resolver.unmerge_entities(merged["merge_id"], review_method="entity_review_api")
        self.assertEqual((await self.store.list_merge_journal())[0]["status"], "applied")
        self.assertTrue(all(row["decision"] == "merged" and row["identity_status"] == "active"
                            for row in await self.store.get_entity_review_decisions()))
        await self.graph.record_entity_source(ids[0], 991712)
        before = await self.graph.review_image(ids)
        with self.assertRaises(MergeDrift):
            await self.resolver.unmerge_entities(merged["merge_id"], review_method="entity_review_api")
        self.assertEqual(before, await self.graph.review_image(ids))
        self.assertEqual((await self.store.list_merge_journal())[0]["status"], "applied")
        self.assertTrue(all(row["decision"] == "merged" and row["identity_status"] == "active"
                            for row in await self.store.get_entity_review_decisions()))

    async def test_group_undo_can_resume_after_graph_restore_and_preserves_prior_vetoes(self):
        from app.entity_decisions import EntityMergeProhibited
        keep, other, separate = [await self.seed(key, "Robin " + key) for key in ("Lake", "Vale", "Wood")]
        await self.resolver.record_decision(other, separate, "never_merge", review_method="entity_review_api")
        before = await self.graph.review_image([keep, other, separate])
        plan = await self.resolver.preview_merge([keep, other])
        result = await self.resolver.merge_entities(keep, other, expected_version=plan["version"], review_method="entity_review_api")
        with patch.object(self.store, "revert_group_review", AsyncMock(side_effect=RuntimeError("ledger unavailable"))):
            with self.assertRaisesRegex(RuntimeError, "ledger unavailable"):
                await self.resolver.unmerge_entities(result["merge_id"], review_method="entity_review_api")
        self.assertEqual((await self.store.list_merge_journal())[0]["status"], "reverting")
        await self.resolver.unmerge_entities(result["merge_id"], review_method="entity_review_api")
        self.assertEqual(before, await self.graph.review_image([keep, other, separate]))
        with self.assertRaises(EntityMergeProhibited):
            await self.resolver.preview_merge([other, separate])

    async def test_restoring_an_unverified_name_preserves_namesake_and_does_not_confirm_it(self):
        target = await self.seed("current", "Robin Lake", aliases=["Robin Vale"])
        namesake = await self.seed("other", "Robin Vale")
        before = await self.graph.review_image([target, namesake])
        info = await self.resolver.identity_review(target)
        removed = await self.resolver.edit_alias(target, info["version"], "remove", "Robin Vale", "",
                                                 review_method="entity_review_api")
        version = (await self.resolver.identity_review(target))["version"]
        await self.resolver.edit_alias(target, version, "undo", "", removed["review_id"], review_method="entity_review_api")
        self.assertEqual(before, await self.graph.review_image([target, namesake]))
        self.assertEqual((await self.resolver.identity_review(target))["aliases"][0]["status"], "unverified")
        self.assertEqual(await self.resolver.resolve_person("Robin Vale", 991711), namesake)

    async def test_alias_edits_restore_provenance_block_replay_and_reject_stale_versions(self):
        from app.entity_decisions import EntityMergeProhibited
        from app.graph import MergeDrift
        target = await self.seed("current", "Robin Lake", docs=[991711], aliases=["Robin Vale", "Unknown"])
        other = await self.seed("collision", "Robin Snow")
        before = await self.graph.review_image([target])
        async def edit(action, value="", undo_id="", version=None):
            current = version or (await self.resolver.identity_review(target))["version"]
            return await self.resolver.edit_alias(target, current, action, value, undo_id, review_method="entity_review_api")
        info = await self.resolver.identity_review(target)
        self.assertEqual(info["aliases"][0]["status"], "unverified")
        with self.assertRaises(EntityMergeProhibited):
            await edit("confirm", "Robin Snow")
        with self.assertRaises(ValueError):
            await edit("confirm", "Lake, Robin")
        added = await edit("confirm", "  Robin  Vale  ")
        with self.assertRaises(MergeDrift):
            await edit("remove", "Robin Vale", version=info["version"])
        self.assertEqual((await self.resolver.identity_review(target))["aliases"][0]["status"], "confirmed")
        with patch.object(self.graph, "record_entity_source", AsyncMock()):
            self.assertEqual(await self.resolver.resolve_person("Robin Vale", 991711), target)
            removed = await edit("remove", "Vale, Robin")
            self.assertFalse(any(row["name"] == "Robin Vale" for row in (await self.resolver.identity_review(target))["aliases"]))
            with self.assertRaises(MergeDrift):
                await edit("undo", undo_id=added["review_id"])
            with self.assertRaises(EntityMergeProhibited):
                await edit("confirm", "Robin Vale")
            await edit("undo", undo_id=removed["review_id"])
            self.assertEqual(await self.resolver.resolve_person("Robin Vale", 991711), target)
            await edit("undo", undo_id=added["review_id"])
            self.assertEqual(before, await self.graph.review_image([target]))
        self.assertTrue(await self.graph.get_node(other))
        self.assertTrue(all(row["status"] == "reverted" for row in
                            (await self.resolver.identity_review(target))["alias_history"]))

    async def test_removed_merge_alias_cannot_reappear_on_reindex(self):
        keep = await self.seed("a", "Elm Design", "Organization")
        old = await self.seed("b", "Elm Studio", "Organization")
        await self.resolver.merge_entities(keep, old, review_method="entity_review_api")
        version = (await self.resolver.identity_review(keep))["version"]
        await self.resolver.edit_alias(keep, version, "remove", "Elm Studio", "", review_method="entity_review_api")
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n {uuid:$uid}) DELETE n", uid=keep)
        rebuilt = await self.seed("rebuilt", "Elm Design", "Organization")
        self.assertNotEqual(await self.resolver.resolve_organization("Elm Studio", 991711), rebuilt)

    async def test_large_review_uses_one_journal_and_restores_quotes_and_batched_vectors(self):
        ids = [self.prefix + str(i) for i in range(120)]
        rows = [{"uuid": uid, "name": "Rory Harper" if i == 0 else "Rory J Harper" if i % 2 else "Rory Jun Harper",
                 "quote": json.dumps([{"quote": f"Rory Harper, Rory J Harper and Rory Jun Harper. Entry {i}."}])}
                for i, uid in enumerate(ids)]
        async with self.graph.driver.session() as session:
            await session.run("""
                CREATE (d:Document {paperless_id:991711, title:'Roster'})
                WITH d UNWIND $rows AS row
                CREATE (n:Person {uuid:row.uuid, name:row.name, source_doc_ids:[991711]}),
                       (d)-[:MENTIONS {source_doc:991711, evidence_json:row.quote}]->(n)
            """, rows=rows)
        await self.store.store_entity_embedding(ids[0], rows[0]["name"], "Person")
        self.store.generate_embedding.reset_mock()
        before = await self.graph.review_image(ids)
        plan = await self.resolver.preview_merge(ids)
        self.assertEqual(len(plan["records"]), 120)
        self.assertEqual(list(plan["documents"]), ["991711"])
        result = await self.resolver.merge_entities(*ids[:2], additional_uuids=tuple(ids[2:]),
                                                    expected_version=plan["version"], review_method="entity_review_api")
        self.store.generate_embedding.assert_not_called()
        self.store.generate_embeddings.assert_not_called()
        self.assertEqual(len(await self.store.list_merge_journal()), 1)
        after = await self.graph.review_image(ids)
        self.assertEqual(len(after["nodes"]), 1)
        self.assertEqual(len(after["edges"]), 1)
        self.assertEqual(len(json.loads(after["edges"][0]["props"]["support_records"][0])["evidence_spans"]), 120)
        await self.resolver.unmerge_entities(result["merge_id"], review_method="entity_review_api")
        self.assertEqual(await self.graph.review_image(ids), before)
        self.store.generate_embeddings.assert_awaited_once()
        self.assertEqual(len(self.store.generate_embeddings.await_args.args[0]), 2)
        self.assertEqual(len(await self.store.get_entity_embedding_names(ids)), 120)

    async def test_living_group_binds_only_its_own_records_then_replays_in_any_order(self):
        ids = [await self.seed(str(i), name) for i, name in enumerate(("Robin West", "Robin M West", "Robin Pine"))]
        other = await self.seed("orphan", "Robin M West")
        plan = await self.resolver.preview_merge(ids)
        await self.resolver.merge_entities(*ids[:2], additional_uuids=(ids[2],),
                                           expected_version=plan["version"], review_method="entity_review_api")
        for name in ("Robin West", "Robin M. West", "Pine, Robin"):
            self.assertEqual(await self.resolver.resolve_person(name, 991711), ids[0])
        async with self.graph.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid IN $ids DELETE n", ids=[ids[0], other])
        rebuilt = await self.resolver.resolve_person("Robin Pine", 991711)
        self.assertEqual(await self.resolver.resolve_person("Robin M. West", 991712), rebuilt)

    async def test_confirmed_alias_on_qualified_record_and_removal_remain_scoped(self):
        target = await self.seed("target", "Robin Vale", identity_hints=["X-701"])
        async def edit(action, name, undo=""):
            current = await self.resolver.identity_review(target)
            return await self.resolver.edit_alias(target, current["version"], action, name, undo,
                                                  review_method="entity_review_api")
        await edit("confirm", "Robin Lake")
        await edit("confirm", "Robin Pine")
        self.assertEqual(await self.resolver.resolve_person("Robin Lake", 991711), target)
        self.assertNotEqual(await self.resolver.resolve_person("Robin Lake", 991712, source="X-702", identity_hint="X-702"), target)
        await edit("remove", "Lake, Robin")
        self.assertNotEqual(await self.resolver.resolve_person("Robin Lake", 991711), target)
        self.assertEqual(await self.resolver.resolve_person("Robin Pine", 991712), target)

    async def test_alias_receipt_failure_rolls_back_graph_and_rejects_stale_edits(self):
        target = await self.seed("target", "Robin Lake")
        before = await self.graph.review_image([target])
        version = (await self.resolver.identity_review(target))["version"]
        write = self.store.set_entity_review_decision_status
        async def fail_activation(left, right, decision, status):
            if status == "active":
                raise RuntimeError("ledger unavailable")
            await write(left, right, decision, status)
        with patch.object(self.store, "set_entity_review_decision_status", fail_activation):
            with self.assertRaisesRegex(RuntimeError, "ledger unavailable"):
                await self.resolver.edit_alias(target, version, "confirm", "Robin Pine", "", review_method="entity_review_api")
        self.assertEqual(before, await self.graph.review_image([target]))
        self.assertEqual((await self.store.get_entity_review_decisions())[0]["identity_status"], "reverted")
