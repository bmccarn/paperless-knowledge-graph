"""Resolver and ingestion-path tests with synthetic, strict storage adapters."""
import copy
import unittest
from unittest.mock import AsyncMock, patch

from tests.runtime import configure_test_environment
configure_test_environment()

from app import entity_resolver as module, pipeline
from app.entity_policy import RESOLUTION_POLICY, human_alias_record, digest
from app.entity_bindings import DocumentBindings
from app.extraction_evidence import validate_entities, validate_relationships
from app.paperless import PaperlessClient
from tests.test_entity_decisions import MemoryGraph, MemoryDecisions, person


def node(uuid, name, kind="Organization", docs=(), **props):
    return {**person(uuid, name, docs), "entity_type": kind, **props}


class EvidenceResolutionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.graph = MemoryGraph()
        self.decisions = MemoryDecisions()
        self.graph.review_store = self.decisions
        self.resolver = module.EntityResolver()
        self.patches = [patch.object(module, "graph_store", self.graph),
                        patch.object(module, "embeddings_store", self.decisions)]
        for item in self.patches:
            item.start()
        self.addCleanup(lambda: [item.stop() for item in reversed(self.patches)])

    async def test_unrelated_candidates_do_not_load_neighborhoods_when_vetoes_exist(self):
        from app.entity_decisions import entity_identity
        canonical = node("canonical", "Example Assurance Company")
        unrelated = [node(f"other-{i}", f"Unrelated Organization {i}") for i in range(100)]
        self.graph.nodes = {n["uuid"]: n for n in [canonical, *unrelated]}
        self.decisions.rows = [{"left_uuid": "other-0", "right_uuid": "other-1", "decision": "split",
            "left_identity": entity_identity(unrelated[0]), "right_identity": entity_identity(unrelated[1]),
            "identity_status": "active", "provenance": "human_review"}]
        with patch.object(self.graph, "get_node", wraps=self.graph.get_node) as neighborhoods:
            self.assertEqual(await self.resolver.resolve_organization("Example Assurance Company", 42), "canonical")
            self.assertEqual([call.args[0] for call in neighborhoods.await_args_list], ["canonical"])

    async def test_unattributed_or_automated_merge_cannot_mutate_or_claim_human_review(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person"), "b": node("b", "Alice Smyth", "Person")}
        original = copy.deepcopy(self.graph.nodes)
        for method in (None, "legacy_unknown", "auto_dedup", "scheduled_sync", "entity_steward"):
            with self.subTest(method=method):
                with self.assertRaisesRegex(ValueError, "Explicit review origin"):
                    await self.resolver.merge_entities("a", "b", review_method=method)
                with self.assertRaisesRegex(ValueError, "Explicit review origin"):
                    await self.resolver.record_decision("a", "b", "split", review_method=method)
                self.assertEqual(self.graph.nodes, original)
                self.assertEqual(self.decisions.rows, [])
        await self.resolver.merge_entities("a", "b", review_method="entity_review_api")
        row = self.decisions.rows[-1]
        self.assertEqual(row["provenance"], "human_review")
        self.assertEqual(row["review_method"], "entity_review_api")
        self.assertTrue(row["review_id"])
        self.assertEqual(self.graph.nodes["a"]["alias_records"][-1]["review_method"], "entity_review_api")

    async def test_merged_label_and_snapshots_do_not_prove_human_review_method(self):
        from app.entity_decisions import entity_identity
        canonical = node("a", "Alice Example", "Person")
        duplicate = node("b", "Alice Smyth", "Person")
        for method in (None, "legacy_unknown", "auto_dedup", "entity_steward"):
            with self.subTest(method=method):
                self.graph.nodes = {"a": copy.deepcopy(canonical)}
                self.decisions.rows = [{"left_uuid": "a", "right_uuid": "b", "decision": "merged", "note": "",
                    "left_identity": entity_identity(canonical), "right_identity": entity_identity(duplicate),
                    "provenance": "human_review", "identity_status": "active", "review_id": "historic-reference",
                    "review_method": method}]
                self.assertNotEqual(await self.resolver.resolve_person("Alice Smyth", 11), "a")

    async def test_mixed_nineteen_legacy_vetoes_hydrate_only_seventeen_known_sides(self):
        self.graph.nodes = {}
        self.decisions.rows = []
        for index in range(19):
            left, right = f"legacy-left-{index}", f"legacy-right-{index}"
            self.decisions.rows.append({"left_uuid": left, "right_uuid": right, "decision": "split",
                                       "note": "original", "created_at": "original-time"})
            if index < 17:
                known = left if index % 2 else right
                self.graph.nodes[known] = node(known, f"Synthetic Person {index}", "Person", [100+index])
        original = copy.deepcopy(self.decisions.rows)
        first = await self.resolver.hydrate_review_identities()
        self.assertEqual(first["hydrated"], 17)
        self.assertEqual(len(first["unresolved"]), 19)
        second = await self.resolver.hydrate_review_identities()
        self.assertEqual(second["hydrated"], 0)
        self.assertEqual(len(second["unresolved"]), 19)
        for index, (before, after) in enumerate(zip(original, self.decisions.rows)):
            for key, value in before.items():
                self.assertEqual(after[key], value)
            self.assertEqual(after["identity_status"], "unresolved_legacy")
            self.assertEqual(sum(bool(after.get(f"{side}_identity")) for side in ("left", "right")), 1 if index < 17 else 0)
            self.assertNotEqual(after.get("provenance"), "human_review")
            self.assertNotEqual(after.get("review_method"), "entity_review_api")

    async def test_similarity_never_auto_links_or_adds_an_alias_matrix(self):
        for kind, canonical, incoming in [
            ("Person", "Alice Jane Example", "Alice J Example"),
            ("Person", "José García", "Jose Garcia"),
            ("Person", "Alicia Example", "Alice Example"),
            ("Organization", "Department of Defense", "U S Department of Energy"),
            ("Organization", "Example Financial", "Example Financial Holdings"),
            ("Organization", "Example Widgets Inc", "Example Widgets LLC"),
            ("Organization", "Orion", "Orion Card/Harbor Bank USA"),
            ("Organization", "Orion", "Orion Finance LLC"),
            ("Product", "Widget 10", "Widget 100"),
        ]:
            with self.subTest(kind=kind, canonical=canonical, incoming=incoming):
                self.graph.nodes = {"existing": node("existing", canonical, kind)}
                embedding = AsyncMock(return_value=[1, 1, 1])
                with patch.object(self.decisions, "generate_embedding", embedding), \
                     patch("openai.AsyncOpenAI", side_effect=AssertionError("name-only model called")):
                    resolved = await self.resolver.resolve(incoming, kind, 11)
                self.assertNotEqual(resolved, "existing")
                self.assertEqual(self.graph.nodes["existing"]["aliases"], [])
                embedding.assert_not_called()

    async def test_unique_exact_and_orthographic_names_are_reused_across_documents(self):
        for kind, canonical, incoming in [
            ("Person", "José García", "Jose\u0301 Garci\u0301a"),
            ("Person", "Alice Example", "Example, Alice"),
            ("Organization", "Example Widgets, Inc.", "Example Widgets Inc"),
            ("Organization", "Acme", "Acme"),
            ("Location", "Paris", "Paris"),
            ("Condition", "Example syndrome", "Example syndrome"),
        ]:
            with self.subTest(kind=kind):
                self.graph.nodes = {"existing": node("existing", canonical, kind, [10])}
                for doc_id in (11, 12, 13):
                    self.assertEqual(await self.resolver.resolve(incoming, kind, doc_id), "existing")
                self.assertEqual(len(self.graph.nodes), 1)
                self.assertEqual(self.graph.nodes["existing"]["source_doc_ids"], [10, 11, 12, 13])
                self.assertEqual(self.graph.nodes["existing"]["aliases"], [])

    async def test_poisoned_legacy_alias_cannot_override_real_canonical_match(self):
        self.graph.nodes = {"bad": node("bad", "Department of Defense", aliases=["U S Department of Energy"]),
                            "good": node("good", "U S Department of Energy")}
        self.assertEqual(await self.resolver.resolve_organization("U S Department of Energy", 11), "good")
        self.graph.nodes.pop("good")
        self.assertNotEqual(await self.resolver.resolve_organization("U S Department of Energy", 12), "bad")
        self.assertEqual(self.graph.nodes["bad"]["aliases"], ["U S Department of Energy"])

    async def test_reviewed_alias_matches_but_ambiguous_reviewed_alias_does_not_pick_first(self):
        for uuid, canonical in [("a", "Alice Example"), ("b", "Alice Smyth")]:
            self.graph.nodes[uuid] = node(uuid, canonical, "Person", alias_records=[human_alias_record(canonical, "Alice Jones", "Person", f"review-{uuid}", review_method="entity_review_api")])
        first = await self.resolver.resolve_person("Alice Jones", 11)
        self.assertNotIn(first, {"a", "b"})
        # The unknown source-local identity must not explode into one UUID per edge.
        self.assertEqual(await self.resolver.resolve_person("Alice Jones", 11), first)
        self.graph.nodes = {"a": self.graph.nodes["a"]}
        self.assertEqual(await self.resolver.resolve_person("Alice Jones", 12), "a")

    async def test_explicit_source_alias_proof_is_not_similarity_or_global_acronym_cache(self):
        from tests.test_entity_review_closure import reviewed_entities, proofs
        self.graph.nodes = {"a": node("a", "Network Entity Systems"), "b": node("b", "New Era Services")}
        first_source = "Network Entity Systems (NES) signed."
        second_source = "New Era Services (NES) signed."
        self.assertEqual(await self.resolver.resolve_organization("NES", 11, source=first_source,
            identity_proofs=proofs(reviewed_entities("Network Entity Systems", "NES", first_source))), "a")
        self.assertEqual(await self.resolver.resolve_organization("NES", 22, source=second_source,
            identity_proofs=proofs(reviewed_entities("New Era Services", "NES", second_source))), "b")
        self.assertNotIn(await self.resolver.resolve_organization("NES", 33), {"a", "b"})
        self.assertEqual(self.graph.nodes["a"]["alias_records"][0]["provenance"], "source_coreference")
        self.assertEqual(self.graph.nodes["a"]["alias_records"][0]["source_hash"], digest(first_source))

    async def test_source_expansion_overrides_global_reviewed_acronym_even_without_alternate_graph_node(self):
        canonical = "Network Entity Systems"
        self.graph.nodes = {"a": node("a", canonical, alias_records=[human_alias_record(canonical, "NES", "Organization", "review-1", review_method="entity_review_api")])}
        alternate = "New Era Services (NES) signed."
        self.assertNotEqual(await self.resolver.resolve_organization("NES", 22, source=alternate), "a")
        ambiguous = "Network Entity Systems (NES) signed. New Era Services (NES) signed."
        self.assertNotEqual(await self.resolver.resolve_organization("NES", 33, source=ambiguous), "a")

    async def test_same_name_different_type_and_context_are_independent(self):
        self.graph.nodes = {"org": node("org", "MERS", "Organization", [11], name_usage="abbreviation"),
                            "condition": node("condition", "MERS", "Condition", [22], name_usage="abbreviation")}
        self.assertEqual(await self.resolver.resolve_organization("MERS", 11), "org")
        self.assertEqual(await self.resolver.resolve_generic("MERS", "Condition", 22), "condition")
        other = await self.resolver.resolve_organization("MERS", 33)
        self.assertNotIn(other, {"org", "condition"})
        self.assertEqual(self.graph.nodes[other]["entity_type"], "Organization")

    async def test_homonym_identifiers_disagree_without_conflation(self):
        source = "Alice Example E-101. Alice Example E-202."
        a = await self.resolver.resolve_person("Alice Example", 11, source=source, identity_hint="E-101")
        b = await self.resolver.resolve_person("Alice Example", 11, source=source, identity_hint="E-202")
        self.assertNotEqual(a, b)
        self.assertEqual(await self.resolver.resolve_person("Alice Example", 22, source=source, identity_hint="E-101"), a)
        self.assertNotIn(await self.resolver.resolve_person("Alice Example", 33), {a, b})
        with self.assertRaises(ValueError):
            await self.resolver.resolve_person("Alice Example", 44, identity_hint="invented")

    async def test_explicit_coreference_and_reviewed_alias_cannot_override_no_merge(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person", [11]),
                            "b": node("b", "Alice Smyth", "Person", [22])}
        await self.resolver.record_decision("a", "b", "never_merge", review_method="entity_review_api")
        self.graph.nodes.pop("b")
        self.graph.nodes["a"]["alias_records"] = [human_alias_record("Alice Example", "Alice Smyth", "Person", "review-1", review_method="entity_review_api")]
        source = "Alice Example also known as Alice Smyth signed."
        self.assertNotEqual(await self.resolver.resolve_person("Alice Smyth", 22, source=source), "a")
        self.assertEqual((await self.resolver.resolve_all_entities())["total_merged"], 0)

    async def test_nineteen_missing_legacy_vetoes_are_preserved_and_quarantined_idempotently(self):
        self.decisions.rows = [{"left_uuid": f"missing-left-{i}", "right_uuid": f"missing-right-{i}",
                                "decision": "never_merge", "note": "legacy decision", "created_at": "original"}
                               for i in range(19)]
        original = copy.deepcopy(self.decisions.rows)
        for _ in range(2):
            report = await self.resolver.hydrate_review_identities()
            self.assertEqual(report["hydrated"], 0)
            self.assertEqual(len(report["unresolved"]), 19)
        self.assertEqual(len(self.decisions.rows), 19)
        for old, row in zip(original, self.decisions.rows):
            self.assertEqual(row, {**old, "identity_status": "unresolved_legacy"})
            self.assertFalse(row.get("left_identity"))
            self.assertFalse(row.get("right_identity"))

    async def test_reviewed_pair_survives_reindex_but_legacy_merged_does_not(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person", [11]),
                            "b": node("b", "Alice Smyth", "Person", [22])}
        await self.resolver.merge_entities("a", "b", review_method="entity_review_api")
        row = self.decisions.rows[-1]
        self.assertEqual(row["provenance"], "human_review")
        self.graph.nodes = {"rebuilt": node("rebuilt", "Alice Example", "Person", [11])}
        self.assertEqual(await self.resolver.resolve_person("Alice Smyth", 33), "rebuilt")
        row["provenance"] = "legacy_unknown"
        self.graph.nodes = {"rebuilt": node("rebuilt", "Alice Example", "Person", [11])}
        self.assertNotEqual(await self.resolver.resolve_person("Alice Smyth", 44), "rebuilt")

    async def test_unmerged_pair_is_not_replayed_or_merged_again(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person", [11]),
                            "b": node("b", "Alice Smyth", "Person", [22])}
        merge_id = (await self.resolver.merge_entities("a", "b", review_method="entity_review_api"))["merge_id"]
        self.assertEqual(self.decisions.journal[merge_id]["status"], "applied")
        for method in (None, "entity_steward", "auto_dedup"):
            with self.assertRaises(ValueError):
                await self.resolver.unmerge_entities(merge_id, review_method=method)
        result = await self.resolver.unmerge_entities(merge_id, "different people", review_method="entity_review_api")
        self.assertEqual(result, {"status": "reverted", "merge_id": merge_id, "reindex_doc_ids": []})
        self.assertEqual(self.decisions.journal[merge_id]["status"], "reverted")
        rows = {row["decision"]: row for row in self.decisions.rows}
        self.assertEqual(rows["merged"]["identity_status"], "reverted")
        self.assertEqual((rows["split"]["provenance"], rows["split"]["review_method"]), ("human_review", "entity_review_api"))
        self.assertEqual(set(self.graph.nodes), {"a", "b"})
        with self.assertRaises(module.EntityMergeProhibited):
            await self.resolver.merge_entities("a", "b", review_method="entity_review_api")
        with self.assertRaisesRegex(ValueError, "already undone"):
            await self.resolver.unmerge_entities(merge_id, review_method="entity_review_api")
        self.graph.nodes = {"rebuilt": node("rebuilt", "Alice Example", "Person", [11])}
        self.assertNotEqual(await self.resolver.resolve_person("Alice Smyth", 33), "rebuilt")

    async def test_human_reviewed_alias_chain_survives_uuid_replacement_without_legacy_poison(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person", [11]),
                            "b": node("b", "Alice Smyth", "Person", [22], aliases=["Unreviewed Poison"]),
                            "c": node("c", "Alice Jones", "Person", [33])}
        await self.resolver.merge_entities("b", "a", review_method="entity_review_api")
        await self.resolver.merge_entities("c", "b", review_method="entity_review_api")
        self.graph.nodes = {"rebuilt": node("rebuilt", "Alice Jones", "Person", [33])}
        self.assertEqual(await self.resolver.resolve_person("Alice Example", 44), "rebuilt")
        self.assertNotEqual(await self.resolver.resolve_person("Unreviewed Poison", 55), "rebuilt")

    async def test_alias_quarantine_overrides_other_alias_records_and_reviewed_pair_replay(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person", [11]), "b": node("b", "Alice Smyth", "Person", [22])}
        await self.resolver.merge_entities("a", "b", review_method="entity_review_api")
        self.graph.nodes["a"].setdefault("alias_records", []).append({"alias": "Alice Smyth", "type": "Person", "status": "quarantined"})
        source = "Alice Example also known as Alice Smyth signed."
        self.assertNotEqual(await self.resolver.resolve_person("Alice Smyth", 33, source=source), "a")
        self.graph.nodes["a"]["resolution_status"] = "quarantined"
        self.assertNotEqual(await self.resolver.resolve_person("Alice Example", 44), "a")

    async def test_partial_legacy_veto_protects_identifiable_side_and_keeps_history(self):
        self.graph.nodes = {"z-left": node("z-left", "Alice Example", "Person", [11])}
        original = {"left_uuid": "z-left", "right_uuid": "a-missing", "decision": "never_merge",
                    "note": "original note", "created_at": "original timestamp"}
        self.decisions.rows = [copy.deepcopy(original)]
        report = await self.resolver.hydrate_review_identities()
        self.assertEqual(report["hydrated"], 1)
        row = self.decisions.rows[0]
        for key, value in original.items():
            self.assertEqual(row[key], value)
        self.assertEqual(row["identity_status"], "unresolved_legacy")
        self.assertTrue(row["left_identity"])
        self.assertFalse(row.get("right_identity"))
        self.assertNotEqual(await self.resolver.resolve_person("Alice Example", 22), "z-left")

    async def test_existing_same_name_ambiguity_is_never_bulk_merged(self):
        self.graph.nodes = {"a": node("a", "Alice Example", "Person", [11]), "b": node("b", "Alice Example", "Person", [22])}
        self.assertEqual((await self.resolver.resolve_all_entities())["total_merged"], 0)
        self.assertEqual(await self.resolver.resolve_person("Alice Example", 22), "b")
        self.assertNotIn(await self.resolver.resolve_person("Alice Example", 33), {"a", "b"})

    async def test_malformed_legacy_canonicals_are_preserved_but_not_resolution_candidates(self):
        for malformed in (None, "", ["Alice Example"], {"name": "Alice Example"}):
            with self.subTest(malformed=malformed):
                self.graph.nodes = {"legacy": node("legacy", malformed, "Person")}
                original = copy.deepcopy(self.graph.nodes["legacy"])
                resolved = await self.resolver.resolve_person("Alice Example", 11)
                self.assertNotEqual(resolved, "legacy")
                self.assertEqual(self.graph.nodes["legacy"], original)
                self.assertEqual((await self.resolver.resolve_all_entities())["total_merged"], 0)
                with self.assertRaisesRegex(ValueError, "Malformed"):
                    await self.resolver.merge_entities("legacy", resolved, review_method="entity_review_api")

    async def test_legacy_resolver_descriptive_metadata_remains_compatible(self):
        individual = await self.resolver.resolve_person("Alice Example", 11, role="signer", description="Source signer")
        organization = await self.resolver.resolve_organization("Example Widgets", 11, org_type="manufacturer", description="Source supplier")
        self.assertEqual(self.graph.nodes[individual]["role"], "signer")
        self.assertEqual(self.graph.nodes[individual]["description"], "Source signer")
        self.assertEqual(self.graph.nodes[organization]["type"], "manufacturer")
        self.assertEqual(self.graph.nodes[organization]["entity_type"], "Organization")

    async def test_invalid_type_and_decision_failure_cannot_create_partial_identity(self):
        for kind in ("", "Unknown", "Person) DETACH DELETE n"):
            with self.assertRaises(ValueError):
                await self.resolver.resolve("Alice Example", kind, 11)
        self.decisions.unavailable = True
        with self.assertRaises(ConnectionError):
            await self.resolver.resolve_person("Alice Example", 11)
        self.assertEqual(self.graph.nodes, {})

    async def test_full_pipeline_binds_corrected_type_once_for_metadata_relationships_and_vectors(self):
        source = "Network Entity Systems (NES) signed for Alice Example."
        proposals = [{"name": name, "type": kind, "description": "Synthetic source",
                      "confidence": .95, "evidence_quote": source}
                     for name, kind in [("NES", "Organization"), ("Alice Example", "Person")]]
        accepted = validate_entities(proposals, source, 0, [])
        rel = validate_relationships([{"from_entity": "NES", "to_entity": "Alice Example",
            "relationship_type": "SIGNED_FOR", "confidence": .95, "rationale": "explicit", "evidence_quote": source}], accepted, source, 0, [])[0]
        implied = {**rel, "relationship": rel["relationship_type"], "inferred": False}
        extracted = {"all_entities": accepted, "implied_relationships": [implied] * 5,
                     "parties": [{"name": "NES"}, {"name": "Alice Example"}]}
        relations = []
        async def write_relation(left, left_type, right, right_type, kind, props):
            for uuid, typ in [(left, left_type), (right, right_type)]:
                if typ != "Document":
                    self.assertEqual(self.graph.nodes[uuid]["entity_type"], typ)
            relations.append((left, left_type, right, right_type, kind, props))
        self.graph.create_relationship = write_relation
        self.decisions.store_entity_embedding = AsyncMock()
        with patch.object(pipeline, "graph_store", self.graph), patch.object(pipeline, "entity_resolver", self.resolver), \
             patch.object(pipeline, "embeddings_store", self.decisions), patch.object(self.resolver, "resolve", wraps=self.resolver.resolve) as resolve:
            bindings = DocumentBindings(11, extracted, source, self.resolver)
            await pipeline._process_extraction(11, "11", "legal_contract", extracted, bindings=bindings)
            await pipeline._process_implied_relationships(11, extracted, bindings=bindings)
            await pipeline._store_entity_embeddings(11, bindings)
            self.assertEqual(resolve.await_count, 2)
        organization = bindings.lookup("NES", "Organization")
        self.assertTrue(all(edge[0] == organization and edge[1] == "Organization" for edge in relations if edge[4] == "SIGNED_FOR"))
        calls = self.decisions.store_entity_embedding.await_args_list
        self.assertEqual(sum(call.kwargs.get("only_missing", False) for call in calls), 0)  # no resolver-time request
        self.assertEqual(sum(not call.kwargs.get("only_missing", False) for call in calls), 2)
        self.assertIsNone(pipeline._document_bindings.get())

    async def test_ingestion_requests_no_vector_while_resolving_and_then_writes_every_resolved_entity(self):
        from app.entity_decisions import entity_identity
        homonyms = [node(f"same-{i}", "Twin Labs") for i in range(2)]
        vetoed = [node("left", "Restricted Labs"), node("right", "Restricted Laboratories")]
        metadata = {
            "medical_lab": {"patient_name": "Alice Example", "provider": "Twin Labs", "ordering_physician": "Dana Example", "diagnoses": ["Synthetic Fever"]},
            "financial_invoice": {"vendor": "Restricted Labs"},
            "legal_contract": {"parties": [{"name": "Twin Labs Inc"}, {"name": "Alice Example"}, {"name": "Dr. Alice Example"}]},
            "insurance": {"provider": "Twin Labs", "policyholder": "Alice Example"},
            "government_tax": {"filer_name": "Alice Example", "preparer": "Dana Example"},
            "property_home": {"parties": [{"name": "Alice Example"}]},
            "military": {"service_member": "Alice Example", "branch": "Synthetic Guard", "unit": "Unit Nine", "base": "Fort Example",
                         "disability_ratings": [{"condition": "Synthetic Strain", "percentage": 10}], "conditions": ["Synthetic Fever"],
                         "organizations": ["Twin Labs"], "locations": [{"name": "Example City"}]},
            "general": {"people": ["Alice Example"], "organizations": ["Twin Labs", "Restricted Labs"]},
        }
        accepted = [{"name": name, "type": kind} for name, kind in [("Alice Example", "Person"), ("Twin Labs", "Organization"),
            ("Restricted Labs", "Organization"), ("Example City", "Location"), ("Form Nine", "Document"), ("Example Day", "Event")]]
        for doc_type, fields in metadata.items():
            for extracted in (fields, {**fields, "all_entities": accepted}):
                with self.subTest(doc_type=doc_type, authoritative="all_entities" in extracted):
                    self.graph.nodes = {n["uuid"]: copy.deepcopy(n) for n in [*homonyms, *vetoed]}
                    self.decisions.rows = [{"left_uuid": "left", "right_uuid": "right", "decision": "split",
                        "left_identity": entity_identity(vetoed[0]), "right_identity": entity_identity(vetoed[1]),
                        "identity_status": "active", "provenance": "human_review"}]
                    self.graph.create_relationship = AsyncMock()
                    store = self.decisions.store_entity_embedding = AsyncMock()
                    returned, resolve = [], self.resolver.resolve
                    async def record(*args, **kwargs):
                        returned.append(await resolve(*args, **kwargs))
                        return returned[-1]
                    bindings = DocumentBindings(11, extracted, "", self.resolver)
                    with patch.object(pipeline, "graph_store", self.graph), patch.object(pipeline, "entity_resolver", self.resolver), \
                         patch.object(pipeline, "embeddings_store", self.decisions), patch.object(self.resolver, "resolve", record):
                        await pipeline._process_extraction(11, "11", doc_type, extracted, bindings=bindings)
                        store.assert_not_awaited()
                        await pipeline._store_entity_embeddings(11, bindings)
                    self.assertTrue(returned)
                    self.assertLessEqual(set(returned), {call.args[0] for call in store.await_args_list})

    async def test_resolving_outside_ingestion_still_fills_a_missing_vector(self):
        self.graph.nodes = {"existing": node("existing", "Twin Labs")}
        self.assertEqual(await self.resolver.resolve("Twin Labs", "Organization", 11), "existing")
        created = await self.resolver.resolve("New Labs", "Organization", 11)
        with patch.object(pipeline, "entity_resolver", self.resolver):  # no document bindings: nothing writes the row later
            unbound = await pipeline._resolve_entity("Other Labs", "Organization", 11)
        self.assertEqual(set(self.decisions.embeddings), {"existing", created, str(unbound)})

    async def test_a_deadlock_while_binding_a_source_is_retried_not_fatal(self):
        from neo4j.exceptions import Neo4jError
        self.graph.nodes = {"existing": node("existing", "Twin Labs")}
        deadlock = Neo4jError._hydrate_neo4j(code="Neo.TransientError.Transaction.DeadlockDetected",
                                             message="ForsetiClient[1] can't acquire UpdateLock on NODE(1)")
        write, attempts = self.graph.record_entity_source, []
        async def victim(*args, **kwargs):
            attempts.append(args)
            if len(attempts) == 1:
                raise deadlock
            await write(*args, **kwargs)
        with patch.object(self.graph, "record_entity_source", victim), patch("app.retry.asyncio.sleep", AsyncMock()):
            self.assertEqual(await self.resolver.resolve("Twin Labs", "Organization", 11), "existing")
        self.assertEqual(len(attempts), 2)
        self.assertEqual(self.graph.nodes["existing"]["source_doc_ids"], [11])

    async def test_missing_relationship_binding_fails_closed_not_creates_endpoint(self):
        extracted = {"all_entities": [], "implied_relationships": [{"from_entity": "Unknown", "to_entity": "Unknown"}]}
        bindings = DocumentBindings(11, extracted, "", self.resolver)
        with self.assertRaisesRegex(ValueError, "endpoint"):
            await pipeline._process_implied_relationships(11, extracted, bindings=bindings)
        with self.assertRaisesRegex(ValueError, "bindings"):
            await pipeline._process_implied_relationships(11, extracted)
        self.assertEqual(self.graph.nodes, {})


class FingerprintTests(unittest.TestCase):
    def test_resolution_policy_invalidates_markers_without_changing_ocr_hash(self):
        doc = {"content": "Synthetic source", "title": "Synthetic title", "tags": []}
        before = PaperlessClient.ingestion_fingerprint(doc)
        with patch("app.entity_policy.RESOLUTION_POLICY", "future-policy"):
            self.assertNotEqual(PaperlessClient.ingestion_fingerprint(doc), before)
        self.assertEqual(PaperlessClient.content_hash(doc["content"]), digest(doc["content"]))
