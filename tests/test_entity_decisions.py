"""Public entity-resolution/review regressions using controlled storage adapters."""
import copy
import asyncio
import json
import os
import unittest
import uuid
from urllib.parse import urlparse
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from tests.runtime import configure_test_environment

configure_test_environment()
os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"

from app import entity_resolver as resolver_module
from app import entity_steward as steward_module
from app import main as main_module
from app import cache as cache_module
from app import graph as graph_module
from app.graph import GraphStore
from neo4j import AsyncGraphDatabase


class MemoryDecisions:
    def __init__(self, rows=()):
        self.rows = copy.deepcopy(list(rows))
        self.unavailable = False
        self.journal = {}
        self.embeddings = {}

    async def get_entity_review_decisions(self):
        if self.unavailable:
            raise ConnectionError("decision store unavailable")
        return copy.deepcopy(self.rows)

    async def preserve_alias_revocations(self, rows):
        if self.unavailable:
            raise ConnectionError("decision store unavailable")
        for row in rows:
            if not any((old["left_uuid"], old["right_uuid"], old["decision"]) ==
                       (row["left_uuid"], row["right_uuid"], row["decision"]) for old in self.rows):
                self.rows.append(copy.deepcopy(row))

    async def add_entity_review_decision(self, left_uuid, right_uuid, decision, note="", **identities):
        if self.unavailable:
            raise ConnectionError("decision store unavailable")
        row = {"left_uuid": left_uuid, "right_uuid": right_uuid, "decision": decision, "note": note, **identities}
        if left_uuid > right_uuid:
            row["left_uuid"], row["right_uuid"] = right_uuid, left_uuid
            row["left_identity"], row["right_identity"] = row.get("right_identity"), row.get("left_identity")
        self.rows = [old for old in self.rows if (old["left_uuid"], old["right_uuid"], old["decision"]) != (row["left_uuid"], row["right_uuid"], decision)]
        self.rows.append(copy.deepcopy(row))
        return copy.deepcopy(row)

    async def hydrate_entity_review_identities(self, incoming, status):
        for row in self.rows:
            if (row["left_uuid"], row["right_uuid"], row["decision"]) == (incoming["left_uuid"], incoming["right_uuid"], incoming["decision"]):
                for side in ("left", "right"):
                    if not row.get(f"{side}_identity") and incoming.get(f"{side}_identity"):
                        row[f"{side}_identity"] = copy.deepcopy(incoming[f"{side}_identity"])
                row["identity_status"] = status
                return
        raise ValueError("Legacy decision disappeared")

    async def store_entity_embedding(self, entity_uuid, name, kind="", content="", *, only_missing=False):
        if self.unavailable:
            raise ConnectionError("embedding store unavailable")
        if only_missing and entity_uuid in self.embeddings:
            return False
        self.embeddings[entity_uuid] = (name, kind, content)
        return True

    async def generate_embedding(self, text):
        return []

    async def generate_embeddings(self, texts):
        return [[1.0] for _ in texts]

    async def insert_merge_journal(self, row):
        status = self.journal.get(row["merge_id"], {}).get("status", "pending")
        self.journal[row["merge_id"]] = {**json.loads(json.dumps(row)), "status": status}

    async def get_merge_journal(self, merge_id):
        return copy.deepcopy(self.journal.get(merge_id))

    async def set_merge_journal_status(self, merge_id, status, *, reverted_by=None, note=None):
        if merge_id in self.journal:
            self.journal[merge_id]["status"] = status

    async def set_entity_review_decision_status(self, left_uuid, right_uuid, decision, status):
        for row in self.rows:
            if (row["left_uuid"], row["right_uuid"], row["decision"]) == (*sorted([left_uuid, right_uuid]), decision):
                row["identity_status"] = status

    async def restore_merge_embedding(self, merge_id):
        pass

    async def get_entity_embedding_name(self, entity_uuid):
        return self.embeddings.get(entity_uuid, (None,))[0]

    async def delete_entity_embeddings(self, entity_uuids):
        for entity_uuid in entity_uuids:
            self.embeddings.pop(entity_uuid, None)


class MemoryGraph:
    def __init__(self, nodes=()):
        self.nodes = {n["uuid"]: copy.deepcopy(n) for n in nodes}
        self.sequence = 0
        self.driver = SimpleNamespace(session=lambda: MemorySession(self))
        self.review_store = None
        self.candidate_requests = []

    async def protect_review_anchor(self, node_uuid):
        if node_uuid in self.nodes:
            self.nodes[node_uuid]["review_anchor"] = True

    async def get_entities_by_type(self, kind):
        return [copy.deepcopy(n) for n in self.nodes.values() if n["entity_type"] == kind]

    async def get_entity_candidates(self, kind, tokens, isolated_key):
        """The real store may leave nodes out; a fake that returns all of them is a valid answer."""
        self.candidate_requests.append((kind, tokens))
        return await self.get_entities_by_type(kind)

    async def record_entity_source(self, node_uuid, doc_id, *, identity_hint=""):
        node = self.nodes[node_uuid]
        node["source_doc_ids"] = sorted(set(node.get("source_doc_ids", [])) | {doc_id})
        if identity_hint:
            node["identity_hints"] = sorted(set(node.get("identity_hints", [])) | {identity_hint})

    async def add_entity_alias_record(self, node_uuid, record):
        node = self.nodes[node_uuid]
        node.setdefault("alias_records", []).append(copy.deepcopy(record))
        node.setdefault("aliases", []).append(record["alias"])

    async def get_node(self, node_uuid):
        node = self.nodes.get(node_uuid)
        return {"labels": [node["entity_type"]], "properties": copy.deepcopy(node), "relationships": []} if node else None

    async def create_node(self, label, properties):
        self.sequence += 1
        node_uuid = f"created-{self.sequence}"
        self.nodes[node_uuid] = {**copy.deepcopy(properties), "uuid": node_uuid, "entity_type": label}
        return node_uuid

    async def merge_entities(self, primary_uuid, duplicate_uuid, *, merge_id, review_id=None, review_method=None):
        if self.review_store:
            before = [{"labels": [self.nodes[u]["entity_type"]], "props": copy.deepcopy(self.nodes[u])} for u in (primary_uuid, duplicate_uuid)]
            await self.review_store.insert_merge_journal({"merge_id": merge_id, "review_id": review_id, "primary_uuid": primary_uuid,
                "duplicate_uuid": duplicate_uuid, "review_method": review_method or "",
                "before_image": {"nodes": before, "edges": []}})
        primary = self.nodes[primary_uuid]
        duplicate = self.nodes.pop(duplicate_uuid)
        primary["aliases"] = [a for a in dict.fromkeys([*primary.get("aliases", []), duplicate.get("name"), *duplicate.get("aliases", [])]) if a]
        primary["source_doc_ids"] = sorted(set(primary.get("source_doc_ids", [])) | set(duplicate.get("source_doc_ids", [])))
        if review_id:
            from app.entity_policy import human_alias_record, trusted_aliases
            aliases = trusted_aliases(duplicate, primary["entity_type"], -1, "")
            for alias in [duplicate["name"], *aliases]:
                primary.setdefault("alias_records", []).append(human_alias_record(primary["name"], alias, primary["entity_type"], review_id, review_method="entity_review_api"))
        return await self.get_node(primary_uuid)

    async def unmerge_entities(self, journal):
        """No drift check: the exact-state proof is in GraphEntityMergeTests."""
        if journal["duplicate_uuid"] in self.nodes:
            return "already_restored"
        for node in journal["before_image"]["nodes"]:
            self.nodes[node["props"]["uuid"]] = copy.deepcopy(node["props"])
        return "restored"


class MemorySession:
    """Legacy graph-driver adapter; public tests do not inspect its queries."""
    def __init__(self, graph):
        self.graph = graph

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def run(self, query, **values):
        record = None
        records = []
        if "toLower($name)" in query:
            for node in self.graph.nodes.values():
                if node["name"].lower() == values["name"].lower():
                    records.append({"uuid": node["uuid"], "props": copy.deepcopy(node)})
            record = records[0] if records else None
        elif "DETACH DELETE n" in query:
            self.graph.nodes.pop(values["uuid"], None)
        elif "SET n.name = $name" in query:
            self.graph.nodes[values["uuid"]]["name"] = values["name"]
        elif "n.aliases = CASE" in query:
            self.graph.nodes[values["uuid"]].setdefault("aliases", []).append(values["alias"])
        elif "SET n.description = $desc" in query:
            self.graph.nodes[values["uuid"]]["description"] = values["desc"]
        async def single():
            return record
        async def data():
            return records
        return SimpleNamespace(single=single, data=data)


def person(node_uuid, name="John Smith", documents=()):
    return {"uuid": node_uuid, "name": name, "entity_type": "Person", "aliases": [], "source_doc_ids": list(documents)}


class EntityDecisionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.graph = MemoryGraph([person("left"), person("right")])
        self.decisions = MemoryDecisions()
        self.graph.review_store = self.decisions
        self.patch_graph = patch.object(resolver_module, "graph_store", self.graph)
        self.patch_decisions = patch.object(resolver_module, "embeddings_store", self.decisions)
        self.patch_graph.start()
        self.patch_decisions.start()
        self.addCleanup(self.patch_graph.stop)
        self.addCleanup(self.patch_decisions.stop)
        self.resolver = resolver_module.EntityResolver()

    async def test_split_prevents_an_otherwise_eligible_bulk_merge(self):
        self.decisions.rows = [{"left_uuid": "right", "right_uuid": "left", "decision": "split", "note": "different people"}]
        report = await self.resolver.resolve_all_entities()
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["total_merged"], 0)
        self.assertTrue(any("decision" in row["reason"] for row in report["skipped"]))

    async def test_split_acceptance_waits_for_inflight_identity_resolution(self):
        self.graph.nodes = {"left": person("left", documents=[11]), "right": person("right", documents=[22])}
        entered, release, accepted = asyncio.Event(), asyncio.Event(), asyncio.Event()
        original = self.graph.get_entities_by_type
        async def paused_find(name):
            entered.set()
            await release.wait()
            return await original(name)
        self.graph.get_entities_by_type = paused_find
        lookup = asyncio.create_task(self.resolver.resolve_person("John Smith", 22))
        await entered.wait()
        async def record():
            result = await self.resolver.record_decision("left", "right", "split", review_method="entity_review_api")
            accepted.set()
            return result
        decision = asyncio.create_task(record())
        try:
            await asyncio.sleep(0)
            self.assertFalse(accepted.is_set(), "A split cannot be acknowledged while an older lookup is still deciding")
        finally:
            release.set()
            await lookup
            await decision
        self.assertEqual(await self.resolver.resolve_person("John Smith", 22), "right")

    async def test_review_serialization_covers_organizations_and_generic_entities(self):
        for kind, name in (("Organization", "Example Company"), ("Condition", "Example Condition")):
            with self.subTest(kind=kind):
                self.graph.nodes = {key: {**person(key, name, docs), "entity_type": kind}
                                    for key, docs in (("left", [11]), ("right", [22]))}
                self.decisions.rows = []
                entered, release = asyncio.Event(), asyncio.Event()
                original_read = self.decisions.get_entity_review_decisions
                async def paused_read():
                    rows = await original_read()
                    entered.set()
                    await release.wait()
                    return rows
                with patch.object(self.decisions, "get_entity_review_decisions", paused_read):
                    resolve = lambda: self.resolver.resolve_organization(name, 22) if kind == "Organization" else self.resolver.resolve_generic(name, kind, 22)
                    lookup = asyncio.create_task(resolve())
                    await entered.wait()
                    decision = asyncio.create_task(self.resolver.record_decision("left", "right", "split", review_method="entity_review_api"))
                    try:
                        await asyncio.sleep(0)
                        self.assertFalse(decision.done())
                    finally:
                        release.set()
                        await lookup
                        await decision
                    self.assertEqual(await resolve(), "right")

    async def test_source_less_person_type_is_not_rewritten_from_name(self):
        result = await asyncio.wait_for(self.resolver.resolve_person("Example Insurance", 11), timeout=1)
        self.assertEqual((await self.graph.get_node(result))["labels"], ["Person"])

    async def test_generic_resolution_after_deletion_returns_a_live_identity(self):
        original = await self.resolver.resolve_generic("Example Condition", "Condition", 11)
        self.graph.nodes.pop(original)
        replacement = await self.resolver.resolve_generic("Example Condition", "Condition", 11)
        self.assertNotEqual(replacement, original)
        self.assertIsNotNone(await self.graph.get_node(replacement))

    async def test_recorded_split_survives_reindex_with_new_graph_uuids(self):
        self.graph.nodes["left"] = person("left", "John Smith", [11])
        self.graph.nodes["right"] = person("right", "John Smyth", [22])
        await self.resolver.record_decision("left", "right", "split", "different people", review_method="entity_review_api")
        self.graph.nodes = {
            "new-left": person("new-left", "John Smith", [11]),
            "new-right": person("new-right", "John Smyth", [22]),
        }
        report = await self.resolver.resolve_all_entities()
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["total_merged"], 0)
        self.assertTrue(any("decision" in row["reason"] for row in report["skipped"]))

    async def test_ingestion_does_not_match_a_prohibited_fuzzy_person(self):
        self.graph.nodes["left"] = person("left", "John Smith", [11])
        self.graph.nodes["right"] = person("right", "John Smyth", [22])
        await self.resolver.record_decision("left", "right", "never_merge", review_method="entity_review_api")
        self.graph.nodes.pop("right")
        resolved = await self.resolver.resolve_person("John Smyth", 22)
        self.assertNotEqual(resolved, "left")
        self.assertEqual((await self.graph.get_node(resolved))["properties"]["name"], "John Smyth")

    async def test_legacy_veto_is_hydrated_before_its_graph_identity_disappears(self):
        self.graph.nodes["right"]["name"] = "John Smyth"
        self.decisions.rows = [{"left_uuid": "left", "right_uuid": "right", "decision": "never_merge", "note": "different people"}]
        report = await self.resolver.hydrate_review_identities()
        self.assertEqual(report["hydrated"], 1)
        self.assertEqual(report["unresolved"], [])
        self.assertEqual((await self.resolver.hydrate_review_identities())["hydrated"], 0)
        self.graph.nodes = {"new-left": person("new-left"), "new-right": person("new-right", "John Smyth")}
        merged = await self.resolver.resolve_all_entities()
        self.assertEqual(merged["total_merged"], 0)

    async def test_manual_merge_rejects_a_veto_and_keeps_both_entities(self):
        await self.resolver.record_decision("left", "right", "split", review_method="entity_review_api")
        with self.assertRaisesRegex(ValueError, "decision"):
            await self.resolver.merge_entities("right", "left", review_method="entity_review_api")
        self.assertIsNotNone(await self.graph.get_node("left"))
        self.assertIsNotNone(await self.graph.get_node("right"))

    async def test_allowed_canonical_merge_preserves_existing_veto(self):
        self.graph.nodes["left"] = person("left", "John Smith", [11])
        self.graph.nodes["right"] = person("right", "John Smyth", [22])
        self.graph.nodes["canonical"] = person("canonical", "John Alexander Smith", [11])
        await self.resolver.record_decision("left", "right", "never_merge", review_method="entity_review_api")
        merged = await self.resolver.merge_entities("canonical", "left", review_method="entity_review_api")
        self.assertEqual(merged["properties"]["uuid"], "canonical")
        self.graph.nodes = {
            "rebuilt-canonical": person("rebuilt-canonical", "John Alexander Smith", [11]),
            "rebuilt-right": person("rebuilt-right", "John Smyth", [22]),
        }
        with self.assertRaisesRegex(ValueError, "decision"):
            await self.resolver.merge_entities("rebuilt-canonical", "rebuilt-right", review_method="entity_review_api")

    async def test_human_merge_carries_a_related_veto_to_the_surviving_name(self):
        self.graph.nodes = {
            "canonical": person("canonical", "John Alexander Smith", [11]),
            "left": person("left", "John Smith", [11]),
            "right": person("right", "John Smyth", [22]),
        }
        await self.resolver.record_decision("left", "right", "split", review_method="entity_review_api")
        report = await self.resolver.resolve_all_entities()
        self.assertEqual(report["total_merged"], 0)
        await self.resolver.merge_entities("canonical", "left", review_method="entity_review_api")
        self.graph.nodes = {
            "rebuilt-canonical": person("rebuilt-canonical", "John Alexander Smith", [11]),
            "rebuilt-right": person("rebuilt-right", "John Smyth", [22]),
        }
        with self.assertRaisesRegex(ValueError, "decision"):
            await self.resolver.merge_entities("rebuilt-canonical", "rebuilt-right", review_method="entity_review_api")

    async def test_same_name_split_reuses_the_entity_for_the_correct_source(self):
        self.graph.nodes = {
            node_uuid: {**person(node_uuid, "Shared entity", docs), "entity_type": "Condition"}
            for node_uuid, docs in (("left", [11]), ("right", [22]))
        }
        await self.resolver.record_decision("left", "right", "split", review_method="entity_review_api")
        resolved = await self.resolver.resolve_generic("Shared entity", "Condition", 22)
        self.assertEqual(resolved, "right")
        self.assertEqual(await self.resolver.resolve_generic("Shared entity", "Condition", 22), "right")

    async def test_review_routes_record_identities_and_report_a_prohibited_merge(self):
        with patch.object(main_module, "entity_resolver", self.resolver), patch.object(main_module, "embeddings_store", self.decisions), patch.object(main_module, "graph_store", self.graph):
            recorded = await main_module.entity_review_split(main_module.EntityDecisionRequest(left_uuid="left", right_uuid="right", note="different people"))
            self.assertEqual(recorded["decision"]["left_identity"]["type"], "Person")
            self.assertEqual(recorded["decision"]["review_method"], "entity_review_api")
            self.assertTrue(recorded["decision"]["review_id"])
            with self.assertRaises(main_module.HTTPException) as raised:
                await main_module.entity_review_merge(main_module.EntityMergeRequest(primary_uuid="left", duplicate_uuid="right"))
            self.assertEqual(raised.exception.status_code, 409)

    async def test_decision_store_failure_prevents_resolution_and_merge(self):
        self.decisions.unavailable = True
        original = copy.deepcopy(self.graph.nodes)
        for operation in (
            lambda: self.resolver.resolve_person("John Smith", 11),
            lambda: self.resolver.resolve_organization("Example Company", 11),
            lambda: self.resolver.resolve_generic("Example Condition", "Condition", 11),
            lambda: self.resolver.merge_entities("left", "right", review_method="entity_review_api"),
            lambda: self.resolver.resolve_all_entities(),
        ):
            with self.assertRaises(ConnectionError):
                await operation()
            self.assertEqual(self.graph.nodes, original)

    async def test_ignored_pair_can_merge_without_overriding_an_existing_veto(self):
        await self.resolver.record_decision("left", "right", "ignore", review_method="entity_review_api")
        self.assertEqual((await self.resolver.resolve_all_entities())["total_merged"], 0)
        await self.resolver.merge_entities("left", "right", review_method="entity_review_api")
        self.graph.nodes = {"left": person("left"), "right": person("right")}
        await self.resolver.record_decision("left", "right", "split", review_method="entity_review_api")
        await self.resolver.record_decision("left", "right", "ignore", review_method="entity_review_api")
        self.assertEqual((await self.resolver.resolve_all_entities())["total_merged"], 0)

    async def test_same_name_person_and_organization_veto_allows_correct_source(self):
        for label, resolve in (("Person", self.resolver.resolve_person), ("Organization", self.resolver.resolve_organization)):
            self.decisions.rows = []
            self.graph.nodes = {key: {**person(key, "Shared Name", docs), "entity_type": label}
                                for key, docs in (("left", [11]), ("right", [22]))}
            await self.resolver.record_decision("left", "right", "split", review_method="entity_review_api")
            self.assertEqual(await resolve("Shared Name", 22), "right")
            self.graph.nodes.pop("right")
            replacement = await resolve("Shared Name", 22)
            self.assertNotEqual(replacement, "left")
            self.assertEqual(await resolve("Shared Name", 22), replacement)

    async def test_name_only_model_has_no_identity_authority(self):
        self.graph.nodes = {"left": person("left")}
        model = AsyncMock(side_effect=AssertionError("No name-only model may be called"))
        with patch("openai.AsyncOpenAI", model):
            for name in ("John Smythee", "Jonathan Smith", "John A Smith"):
                self.assertNotEqual(await self.resolver.resolve_person(name, 22), "left")
        model.assert_not_called()

    async def test_steward_records_review_for_unsafe_agent_merge(self):
        candidate = {"score": 100, "label": "Person", "left": {"uuid": "left", "name": "John Smith"},
                     "right": {"uuid": "right", "name": "John Smith"}}
        graph = SimpleNamespace(get_entity_review_candidates=AsyncMock(return_value=[candidate]),
                                get_entities_by_type=AsyncMock(return_value=[]))
        reviewer = SimpleNamespace(review_entity_candidate=AsyncMock(return_value={"recommendation": "merge", "risk": "low", "confidence": .99}))
        with patch.object(steward_module, "graph_store", graph), patch.object(steward_module, "embeddings_store", self.decisions), patch.object(steward_module, "strands_orchestrator", reviewer):
            report = await steward_module.EntitySteward().run_once()
        self.assertEqual(report["suggest_review"], 1)
        self.assertEqual(report["suggest_merge"], 0)
        self.assertEqual(self.decisions.rows[-1]["decision"], "suggest_review")

    async def test_failed_merge_routes_clear_answers_from_before_partial_mutation(self):
        failing = SimpleNamespace(resolve_all_entities=AsyncMock(side_effect=RuntimeError("metadata failed after graph write")),
                                  merge_entities=AsyncMock(side_effect=RuntimeError("metadata failed after graph write")),
                                  unmerge_entities=AsyncMock(side_effect=RuntimeError("graph restore failed after decision write")))
        for operation in (main_module.resolve_entities,
                          lambda: main_module.entity_review_merge(main_module.EntityMergeRequest(primary_uuid="left", duplicate_uuid="right")),
                          lambda: main_module.entity_review_unmerge(main_module.EntityUnmergeRequest(merge_id="m"))):
            cache_module.query_cache.set("answer-before-merge", {"answer": "old entity identity"})
            with patch.object(main_module, "entity_resolver", failing), self.assertRaises(main_module.HTTPException):
                await operation()
            self.assertIsNone(cache_module.query_cache.get("answer-before-merge"))


    async def test_drifted_unmerge_route_reindexes_the_duplicate_documents(self):
        conflict = {"status": "conflict", "merge_id": "m", "reindex_doc_ids": [11, 22]}
        resolver = SimpleNamespace(unmerge_entities=AsyncMock(return_value=conflict))
        reindex = AsyncMock(return_value=("reindex-task", "started"))
        with patch.object(main_module, "entity_resolver", resolver), patch.object(main_module, "_run_reindex_documents_task", reindex):
            result = await main_module.entity_review_unmerge(main_module.EntityUnmergeRequest(merge_id="m"))
        self.assertEqual(result["reindex_task_id"], "reindex-task")
        self.assertEqual(reindex.await_args.args[0], [11, 22])


class MergeRiskFlagTests(unittest.TestCase):
    def test_identifier_conflict_needs_the_same_property_with_no_shared_value(self):
        def flags(left, right):
            return graph_module._merge_risk_flags({"uuid": "a", **left}, {"uuid": "b", **right}, [])
        self.assertIn("conflicting_identifiers", flags({"policy_number": "POL-1111"}, {"policy_number": "POL-2222"}))
        self.assertNotIn("conflicting_identifiers", flags({"policy_number": ["POL-1111", "POL-3333"]},
                                                          {"policy_number": ["pol-3333"]}))
        self.assertNotIn("conflicting_identifiers", flags({"policy_number": "POL-1111"}, {"reference_number": "REF-2222"}))


class StewardRecommendationTests(unittest.TestCase):
    def test_merge_suggestion_requires_both_low_risk_and_confident_assessment(self):
        for deterministic_risk, agent_risk, confidence in [
            ("high", "high", .01), ("high", "low", .99),
            ("low", "high", .99), ("low", "low", .81),
            ("low", "low", "unknown"), ("low", "low", float("nan")),
            ("low", "low", float("inf")), ("low", "low", 2),
            ("low", "low", True), ("low", None, .99),
        ]:
            with self.subTest(deterministic_risk=deterministic_risk, agent_risk=agent_risk, confidence=confidence):
                result = steward_module.choose_recommendation(
                    {"recommendation": "review", "risk": deterministic_risk},
                    {"recommendation": "merge", "risk": agent_risk, "confidence": confidence},
                )
                self.assertEqual(result, "review")
        self.assertEqual(steward_module.choose_recommendation(
            {"recommendation": "review", "risk": "low"},
            {"recommendation": "merge", "risk": "low", "confidence": .82},
        ), "merge")


@unittest.skipUnless(os.environ.get("NEO4J_TEST_BOLT"), "Set NEO4J_TEST_BOLT to explicitly authorized disposable localhost Neo4j")
class GraphEntityMergeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        uri = os.environ["NEO4J_TEST_BOLT"]
        if urlparse(uri).hostname not in {"localhost", "127.0.0.1"}:
            raise ValueError("Entity merge tests require disposable localhost Neo4j")
        self.driver = AsyncGraphDatabase.driver(uri, auth=None)
        self.store = GraphStore()
        self.store.driver = self.driver
        self.journal = MemoryDecisions()
        self.journal.delete_entity_embeddings = AsyncMock()
        self.store.review_store = self.journal
        self.prefix = f"entity-merge-test-{uuid.uuid4()}-"
        self.keep, self.remove, self.org = [self.prefix + suffix for suffix in ("keep", "remove", "org")]
        async with self.driver.session(database="neo4j") as session:
            await session.run("""
                CREATE (a:Person {uuid:$keep, name:'John Smith', aliases:['First'], entity_type:'Person', source_doc_ids:[11]}),
                       (b:Person {uuid:$remove, name:'John Smyth', aliases:['Second'], entity_type:'Person', source_doc_ids:[22]}),
                       (o:Organization {uuid:$org, name:'Example Company'}),
                       (a)-[:WORKS_AT {source_doc:11, confidence:0.9, inferred:false}]->(o),
                       (b)-[:WORKS_AT {source_doc:22, confidence:0.8, inferred:true}]->(o)
                """, keep=self.keep, remove=self.remove, org=self.org)

    async def asyncTearDown(self):
        async with self.driver.session(database="neo4j") as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix OR n.paperless_id = 991901 DETACH DELETE n",
                              prefix=self.prefix)
        await self.driver.close()

    async def snapshot(self):
        """Every test node and edge, with endpoints keyed by uuid or paperless_id."""
        async with self.driver.session() as session:
            nodes = await (await session.run("""MATCH (n) WHERE n.uuid STARTS WITH $prefix OR n.paperless_id = 991901
                RETURN labels(n) AS labels, properties(n) AS props ORDER BY coalesce(n.uuid, '')""", prefix=self.prefix)).data()
            edges = await (await session.run("""MATCH (a)-[r]->(b)
                WHERE a.uuid STARTS WITH $prefix OR b.uuid STARTS WITH $prefix
                RETURN type(r) AS type, coalesce(a.uuid, toString(a.paperless_id)) AS start,
                       coalesce(b.uuid, toString(b.paperless_id)) AS end, properties(r) AS props""", prefix=self.prefix)).data()
        for node in nodes:
            node["props"].pop("processed_at", None)
        return nodes, sorted(edges, key=lambda edge: json.dumps(edge, sort_keys=True))

    async def rich_pair(self):
        """Every merge loss the journal must undo, on one keep/remove pair."""
        from app.entity_policy import human_alias_record
        await self.store.create_document_node(991901, "Synthetic", "test", "2026-11-14", "test")
        keep_record = json.dumps(human_alias_record("John Smith", "Johnny", "Person", "old-review", review_method="entity_review_api"))
        remove_records = [json.dumps(human_alias_record("John Smyth", "J. Smyth", "Person", "old-review", review_method="entity_review_api")),
                          json.dumps({"alias": "Jon", "type": "Person", "status": "quarantined"})]
        async with self.driver.session() as session:
            await session.run("""
                MATCH (a {uuid:$keep}), (b {uuid:$remove}), (o {uuid:$org}), (d:Document {paperless_id:991901})
                SET a.description = 'Engineer', a.alias_records = [$keep_record], a.identity_hints = ['dob:1970'],
                    a.policy_number = 'POL-1111', b.policy_number = 'POL-2222',
                    b.description = 'Intern', b.role = 'intern', b.resolution_status = 'isolated',
                    b.isolated_source_key = 'k22', b.review_anchor = true, b.alias_records = $remove_records,
                    b.identity_hints = ['dob:1980'], b.source_doc_ids = [11, 22]
                WITH a, b, o, d
                MATCH (a)-[r:WORKS_AT]->(o), (b)-[s:WORKS_AT]->(o)
                SET r.support_records = [$first], s.support_records = [$second], s.source_doc = 11
                CREATE (a)-[:KNOWS {source_doc:11}]->(b), (d)-[:MENTIONS {source_doc:991901}]->(b),
                       (o)-[:EMPLOYS {source_doc:22}]->(b)""",
                keep=self.keep, remove=self.remove, org=self.org, keep_record=keep_record, remove_records=remove_records,
                first=json.dumps({"source_doc": 11, "confidence": .9, "role": "CEO"}),
                second=json.dumps({"source_doc": 11, "confidence": .6, "role": "intern"}))

    async def merge(self, keep=None, remove=None):
        merge_id = str(uuid.uuid4())
        await self.store.merge_entities(keep or self.keep, remove or self.remove, merge_id=merge_id,
                                        review_id="review-" + merge_id, review_method="entity_review_api")
        return self.journal.journal[merge_id]

    async def test_unmerge_restores_the_exact_state_every_merge_loss_destroys(self):
        await self.rich_pair()
        before = await self.snapshot()
        journal = await self.merge()
        self.assertEqual(set(journal["risk_flags"]), {"shared_source_document", "direct_edge", "conflicting_identifiers",
                                                       "different_identity_hints", "scalar_clash:description",
                                                       "scalar_clash:policy_number", "status_carried_over"})
        merged = await self.store.get_node(self.keep)
        self.assertIn("KNOWS", [edge["rel_type"] for edge in merged["relationships"]])  # now a self-loop
        works = next(edge for edge in merged["relationships"] if edge["rel_type"] == "WORKS_AT")
        self.assertEqual(len(works["rel_props"]["support_records"]), 1)  # same-document support collapsed
        self.assertEqual(merged["properties"]["role"], "intern")
        self.assertNotEqual(await self.snapshot(), before)
        self.assertEqual(await self.store.unmerge_entities(journal), "restored")
        self.assertEqual(await self.snapshot(), before)
        self.assertEqual(await self.store.unmerge_entities(journal), "already_restored")
        self.assertEqual(await self.snapshot(), before)

    async def test_unmerge_refuses_drift_without_writing(self):
        journal = await self.merge()
        await self.store.create_relationship(self.keep, "Person", self.org, "Organization", "ADVISES", {"source_doc": 33})
        drifted = await self.snapshot()
        with self.assertRaises(graph_module.MergeDrift):
            await self.store.unmerge_entities(journal)
        self.assertEqual(await self.snapshot(), drifted)

    async def test_chained_merges_undo_last_in_first_out(self):
        third = self.prefix + "third"
        async with self.driver.session() as session:
            await session.run("""MATCH (o {uuid:$org}) CREATE (c:Person {uuid:$third, name:'John Smithe', entity_type:'Person',
                                 source_doc_ids:[44]})-[:WORKS_AT {source_doc:44}]->(o)""", org=self.org, third=third)
        before = await self.snapshot()
        first = await self.merge()
        second = await self.merge(remove=third)
        with self.assertRaises(graph_module.MergeDrift):
            await self.store.unmerge_entities(first)
        await self.store.unmerge_entities(second)
        await self.store.unmerge_entities(first)
        self.assertEqual(await self.snapshot(), before)

    async def test_retried_merge_and_unmerge_transactions_stay_exact(self):
        from neo4j import AsyncSession
        real = AsyncSession.execute_write
        async def retried(session, work, *args, **kwargs):
            async def fail_after_work(tx):
                await work(tx)
                raise RuntimeError("synthetic commit failure")
            with self.assertRaises(RuntimeError):
                await real(session, fail_after_work)
            return await real(session, work, *args, **kwargs)
        await self.rich_pair()
        before = await self.snapshot()
        with patch.object(AsyncSession, "execute_write", retried):
            journal = await self.merge()
            self.assertEqual(len(self.journal.journal), 1)
            self.assertEqual(await self.store.unmerge_entities(journal), "restored")
        self.assertEqual(await self.snapshot(), before)

    async def test_failed_journal_write_leaves_both_entities(self):
        before = await self.snapshot()
        self.journal.insert_merge_journal = AsyncMock(side_effect=ConnectionError("journal unavailable"))
        with self.assertRaises(ConnectionError):
            await self.merge()
        self.assertEqual(await self.snapshot(), before)

    async def test_interrupted_unmerge_resumes_to_the_exact_state(self):
        await self.rich_pair()
        before = await self.snapshot()
        resolver = resolver_module.EntityResolver()
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", self.journal):
            # The status flip after the graph merge fails: the pending row still undoes it.
            with patch.object(self.journal, "set_merge_journal_status", AsyncMock(side_effect=ConnectionError("flip failed"))):
                with self.assertRaises(ConnectionError):
                    await resolver.merge_entities(self.keep, self.remove, review_method="entity_review_api")
            merge_id, = self.journal.journal
            self.assertEqual(self.journal.journal[merge_id]["status"], "pending")
            # A named duplicate's saved row is not restored (see the tests below); the row check after the graph restore can fail.
            for failing in ("unmerge_entities", "get_entity_embedding_name"):
                with self.subTest(failing=failing):
                    target = self.store if failing == "unmerge_entities" else self.journal
                    with patch.object(target, failing, AsyncMock(side_effect=ConnectionError("synthetic outage"))):
                        with self.assertRaises(ConnectionError):
                            await resolver.unmerge_entities(merge_id, review_method="entity_review_api")
                    self.assertEqual(self.journal.journal[merge_id]["status"], "reverting")
                    self.assertTrue(any(row["decision"] == "split" for row in self.journal.rows))
            result = await resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.assertEqual(result["status"], "reverted")
        self.assertEqual(await self.snapshot(), before)

    async def unmerge_and_count_restores(self, nameless):
        await self.rich_pair()
        resolver = resolver_module.EntityResolver()
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", self.journal):
            merge_id = (await resolver.merge_entities(self.keep, self.remove, review_method="entity_review_api"))["merge_id"]
            if nameless:
                for node in self.journal.journal[merge_id]["before_image"]["nodes"]:
                    if node["props"]["uuid"] == self.remove:
                        node["props"].pop("name")
            with patch.object(self.journal, "restore_merge_embedding", AsyncMock()) as restore:
                await resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        return restore.await_count

    async def test_unmerge_does_not_restore_the_saved_row_of_a_named_duplicate(self):
        self.assertEqual(await self.unmerge_and_count_restores(nameless=False), 0)

    async def test_unmerge_restores_the_saved_row_of_a_nameless_duplicate(self):
        self.assertEqual(await self.unmerge_and_count_restores(nameless=True), 1)

    async def test_drift_fallback_resets_merged_fields_and_revokes_the_reviewed_alias(self):
        from app.entity_policy import alias_is_quarantined, trusted_aliases
        await self.rich_pair()
        resolver = resolver_module.EntityResolver()
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", self.journal):
            merge_id = (await resolver.merge_entities(self.keep, self.remove, review_method="entity_review_api"))["merge_id"]
            async with self.driver.session() as session:
                await session.run("""MATCH (n {uuid:$keep}) SET n.description = 'Changed later',
                                     n.aliases = [a IN n.aliases WHERE a <> 'First'] + 'Later'""", keep=self.keep)
            result = await resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.assertEqual(result, {"status": "conflict", "merge_id": merge_id, "reindex_doc_ids": [11, 22]})
        self.assertEqual(self.journal.journal[merge_id]["status"], "conflict")
        props = (await self.store.get_node(self.keep))["properties"]
        self.assertEqual(props["description"], "Changed later")
        for key in ("role", "resolution_status", "isolated_source_key", "review_anchor"):
            self.assertNotIn(key, props)
        self.assertEqual(props["identity_hints"], ["dob:1970"])
        self.assertIn("Later", props["aliases"])
        self.assertEqual(trusted_aliases(props, "Person", -1, ""), ["Johnny"])
        self.assertTrue(alias_is_quarantined(props, "John Smyth", "Person"))
        self.assertNotIn("First", props["aliases"])
        self.assertNotIn("Second", props["aliases"])
        self.assertIsNone(await self.store.get_node(self.remove))

    async def test_unlisted_label_merges_undoes_and_revokes_after_drift(self):
        """Undo restores the journaled labels, so the later writes must find a node that ingestion cannot create."""
        from app.entity_policy import alias_is_quarantined
        async with self.driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid IN $ids REMOVE n:Person SET n:Asset, n.entity_type = 'Asset'",
                              ids=[self.keep, self.remove])
        before = await self.snapshot()
        resolver = resolver_module.EntityResolver()
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", self.journal):
            for drifted in (False, True):
                if drifted:
                    self.journal.rows.clear()  # the first undo records a veto against this pair
                merge_id = (await resolver.merge_entities(self.keep, self.remove, review_method="entity_review_api"))["merge_id"]
                if drifted:
                    await self.store.record_entity_source(self.keep, 33)
                result = await resolver.unmerge_entities(merge_id, review_method="entity_review_api")
                if drifted:
                    self.assertEqual((result["status"], self.journal.journal[merge_id]["status"]), ("conflict", "conflict"))
                    props = (await self.store.get_node(self.keep))["properties"]
                    self.assertTrue(alias_is_quarantined(props, "John Smyth", "Asset"))
                    self.assertIsNone(await self.store.get_node(self.remove))
                else:
                    self.assertEqual(result["status"], "reverted")
                    self.assertEqual(await self.snapshot(), before)
                    self.assertEqual((await self.store.get_entity_name(self.remove))["labels"], ["Asset"])

    async def test_same_name_drift_fallback_does_not_quarantine_the_surviving_name(self):
        from app.entity_policy import alias_is_quarantined
        async with self.driver.session() as session:
            await session.run("MATCH (n {uuid:$remove}) SET n.name = 'John Smith'", remove=self.remove)
        self.store.new_uuid = lambda: self.prefix + str(uuid.uuid4())
        resolver = resolver_module.EntityResolver()
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", self.journal):
            merge_id = (await resolver.merge_entities(self.keep, self.remove, review_method="entity_review_api"))["merge_id"]
            await self.store.create_relationship(self.keep, "Person", self.org, "Organization", "ADVISES", {"source_doc": 33})
            self.assertEqual((await resolver.unmerge_entities(merge_id, review_method="entity_review_api"))["status"], "conflict")
            props = (await self.store.get_node(self.keep))["properties"]
            self.assertFalse(alias_is_quarantined(props, "John Smith", "Person"))
            await self.store.delete_document_graph(22)  # the conflict reindex purges the duplicate's document first
            self.assertEqual(await resolver.resolve_person("John Smith", 11), self.keep)

    async def test_bulk_resolution_leaves_same_source_homonyms_for_human_review(self):
        for kind, name in (("Person", "John Smith"), ("Organization", "Example Company")):
            with self.subTest(kind=kind):
                async with self.driver.session() as session:
                    await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix DETACH DELETE n",
                                      prefix=self.prefix)
                    for node_uuid, documents in ((self.keep, [11]), (self.remove, [22]), (self.org, [11])):
                        await session.run(
                            f"CREATE (n:{kind} {{uuid:$uuid, name:$name, entity_type:$kind, source_doc_ids:$docs}})",
                            uuid=node_uuid, name=name, kind=kind, docs=documents)
                left, right, duplicate = self.keep, self.remove, self.org
                decisions = MemoryDecisions()
                resolver = resolver_module.EntityResolver()
                with patch.object(resolver_module, "graph_store", self.store), \
                     patch.object(resolver_module, "embeddings_store", decisions):
                    await resolver.record_decision(left, right, "split", review_method="entity_review_api")
                    report = await resolver.resolve_all_entities()
                    self.assertEqual(report["errors"], [])
                    survivors = [node for node in (
                        await self.store.get_node(left), await self.store.get_node(duplicate)) if node]
                    self.assertEqual(len(survivors), 2, report)
                    self.assertEqual(survivors[0]["properties"]["source_doc_ids"], [11])
                    other = await self.store.get_node(right)
                    assert other is not None
                    self.assertEqual(other["properties"]["source_doc_ids"], [22])
                    with self.assertRaises(resolver_module.EntityMergeProhibited):
                        await resolver.merge_entities(survivors[0]["properties"]["uuid"], right, review_method="entity_review_api")

    async def test_actual_graph_resolver_roundtrips_source_alias_provenance_and_membership(self):
        from app.entity_policy import trusted_aliases
        from tests.test_entity_review_closure import reviewed_entities, proofs
        resolver = resolver_module.EntityResolver()
        decisions = MemoryDecisions()
        source = "John Smith also known as John Jones signed."
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", decisions):
            self.assertEqual(await resolver.resolve_person("John Smith", 33), self.keep)
            self.assertEqual(await resolver.resolve_person("John Jones", 33, source=source,
                identity_proofs=proofs(reviewed_entities("John Smith", "John Jones", source, "Person"))), self.keep)
        props = (await self.store.get_node(self.keep))["properties"]
        self.assertEqual(props["source_doc_ids"], [11, 33])
        self.assertEqual(trusted_aliases(props, "Person", 33, source), ["John Jones"])
        self.assertEqual(trusted_aliases(props, "Person", 44, source), [])
        await self.store.delete_document_graph(33)
        self.assertEqual((await self.store.get_node(self.keep))["properties"]["source_doc_ids"], [11])

    async def test_actual_human_merge_blesses_only_reviewed_names_not_all_legacy_aliases(self):
        from app.entity_policy import trusted_aliases
        await self.store.merge_entities(self.keep, self.remove, merge_id=str(uuid.uuid4()), review_id="synthetic-review-1", review_method="entity_review_api")
        props = (await self.store.get_node(self.keep))["properties"]
        self.assertEqual(trusted_aliases(props, "Person", -1, ""), ["John Smyth"])
        self.assertEqual(set(props["aliases"]), {"First", "Second", "John Smyth"})

    async def test_actual_automatic_merge_is_journaled_and_undone(self):
        from app.entity_policy import AUTO_MERGE_REVIEW_METHOD
        left, right = self.prefix + "auto-a", self.prefix + "auto-b"
        async with self.driver.session() as session:
            await session.run("""CREATE (:Organization {uuid:$left, name:$name, entity_type:'Organization', source_doc_ids:[11], identity_hints:[]}),
                                        (:Organization {uuid:$right, name:toUpper($name), entity_type:'Organization', source_doc_ids:[22], identity_hints:[]})""",
                              left=left, right=right, name=self.prefix + "Synthetic Merge Co")
        before = await self.snapshot()
        resolver = resolver_module.EntityResolver()
        with patch.object(resolver_module, "graph_store", self.store), patch.object(resolver_module, "embeddings_store", self.journal), \
                patch.object(resolver_module.settings, "entity_steward_auto_merge", "on"):
            self.assertEqual(await resolver.auto_merge_check(right, left),
                             {"blocker": "", "primary_uuid": left, "duplicate_uuid": right})
            merged = await resolver.merge_entities(left, right, review_method=AUTO_MERGE_REVIEW_METHOD)
            survivor = (await self.store.get_node(left))["properties"]
            self.assertEqual(survivor["source_doc_ids"], [11, 22])
            self.assertEqual(survivor.get("alias_records") or [], [])
            journal = self.journal.journal[merged["merge_id"]]
            self.assertEqual((journal["review_id"], journal["review_method"]), (None, AUTO_MERGE_REVIEW_METHOD))
            result = await resolver.unmerge_entities(merged["merge_id"], review_method="entity_review_api")
        self.assertEqual(result["status"], "reverted")
        self.assertEqual(await self.snapshot(), before)
        self.assertEqual({row["decision"]: row["identity_status"] for row in self.journal.rows},
                         {"auto_merged": "reverted", "split": "active"})

    async def test_storage_cannot_mint_human_alias_with_automated_origin(self):
        before_keep = await self.store.get_node(self.keep)
        before_remove = await self.store.get_node(self.remove)
        with self.assertRaisesRegex(ValueError, "explicit review origin"):
            await self.store.merge_entities(self.keep, self.remove, merge_id=str(uuid.uuid4()), review_id="not-human", review_method="auto_dedup")
        self.assertEqual(await self.store.get_node(self.keep), before_keep)
        self.assertEqual(await self.store.get_node(self.remove), before_remove)

    async def test_relationship_type_mismatch_fails_in_storage_not_silently_rebinds(self):
        before = await self.store.get_node(self.keep)
        with self.assertRaisesRegex(ValueError, "endpoints"):
            await self.store.create_relationship(self.keep, "Condition", self.org, "Organization", "KNOWS", {"source_doc": 11})
        self.assertEqual(await self.store.get_node(self.keep), before)

    async def test_merge_preserves_aliases_and_each_documents_relationship_support(self):
        merged = await self.store.merge_entities(self.keep, self.remove, merge_id=str(uuid.uuid4()))
        self.assertEqual(set(merged["properties"]["aliases"]), {"First", "Second", "John Smyth"})
        self.assertEqual(merged["properties"]["source_doc_ids"], [11, 22])
        detail = await self.store.get_node(self.keep)
        relations = [edge for edge in detail["relationships"] if edge["rel_type"] == "WORKS_AT"]
        self.assertEqual(len(relations), 1)
        props = relations[0]["rel_props"]
        self.assertEqual(props["source_doc_ids"], [11, 22])
        self.assertEqual({json.loads(record)["source_doc"] for record in props["support_records"]}, {11, 22})
        self.assertEqual(props["confidence"], .8)
        self.assertTrue(props["inferred"])
        self.assertIsNone(await self.store.get_node(self.remove))

    async def test_merge_rejects_partial_uuid_without_mutation(self):
        with self.assertRaises(ValueError):
            await self.store.merge_entities(self.keep[:-2], self.remove, merge_id=str(uuid.uuid4()))
        self.assertIsNotNone(await self.store.get_node(self.keep))
        self.assertIsNotNone(await self.store.get_node(self.remove))

    async def test_merge_preserves_inbound_support_and_distinct_same_document_quotes(self):
        first = {"source_doc": 11, "confidence": .9, "evidence_spans": [{"text": "John Smith is employed here."}], "rationale": "first quote"}
        second = {"source_doc": 11, "confidence": .8, "evidence_spans": [{"text": "John Smyth is employed here."}], "rationale": "second quote"}
        async with self.driver.session() as session:
            await session.run("""MATCH (a {uuid:$keep})-[r:WORKS_AT]->(), (b {uuid:$remove})-[s:WORKS_AT]->()
                                 SET r.support_records=[$first], s.support_records=[$second], s.source_doc=11
                                 WITH b MATCH (o {uuid:$org}) CREATE (o)-[:EMPLOYS {source_doc:22}]->(b)""",
                              keep=self.keep, remove=self.remove, org=self.org, first=json.dumps(first), second=json.dumps(second))
        await self.store.merge_entities(self.keep, self.remove, merge_id=str(uuid.uuid4()))
        detail = await self.store.get_node(self.keep)
        edge = next(r for r in detail["relationships"] if r["rel_type"] == "WORKS_AT")
        records = [json.loads(value) for value in edge["rel_props"]["support_records"]]
        self.assertEqual(len(records), 1)
        self.assertCountEqual(records[0]["evidence_spans"], first["evidence_spans"] + second["evidence_spans"])
        self.assertCountEqual(records[0]["rationale"], ["first quote", "second quote"])
        inbound = next(r for r in detail["relationships"] if r["rel_type"] == "EMPLOYS")
        self.assertEqual(inbound["direction"], "in")
        self.assertEqual(inbound["rel_props"]["source_doc_ids"], [22])

    async def test_merge_preserves_ingestion_quotes_across_both_evidence_fields(self):
        first = {"quote": "John Smith works at Example.", "start": 0, "end": 28}
        second = {"quote": "John Smyth is employed by Example.", "start": 40, "end": 73}
        await self.store.create_relationship(self.keep, "Person", self.org, "Organization", "WORKS_AT",
            {"source_doc": 11, "evidence_json": json.dumps([first])})
        await self.store.create_relationship(self.remove, "Person", self.org, "Organization", "WORKS_AT",
            {"source_doc": 11, "evidence_json": json.dumps([second]), "evidence_spans": [first]})
        await self.store.merge_entities(self.keep, self.remove, merge_id=str(uuid.uuid4()))
        detail = await self.store.get_node(self.keep)
        edge = next(r for r in detail["relationships"] if r["rel_type"] == "WORKS_AT")
        records = [json.loads(value) for value in edge["rel_props"]["support_records"]]
        record = next(r for r in records if r["source_doc"] == 11)
        self.assertEqual(record.get("evidence_spans"), [first, second])
        self.assertEqual(edge["rel_props"]["source_doc_ids"], [11, 22])
        self.assertEqual(edge["rel_props"]["weight"], 2)

    async def test_invalid_support_rolls_back_all_graph_changes(self):
        async with self.driver.session() as session:
            await session.run("""MATCH (b {uuid:$remove}), (o {uuid:$org})
                                 CREATE (b)-[:INVALID_SUPPORT {support_records:['invalid JSON']}]->(o)""",
                              remove=self.remove, org=self.org)
        before_keep = await self.store.get_node(self.keep)
        before_remove = await self.store.get_node(self.remove)
        with self.assertRaises(ValueError):
            await self.store.merge_entities(self.keep, self.remove, merge_id=str(uuid.uuid4()))
        self.assertEqual(await self.store.get_node(self.keep), before_keep)
        self.assertEqual(await self.store.get_node(self.remove), before_remove)


if __name__ == "__main__":
    unittest.main()
