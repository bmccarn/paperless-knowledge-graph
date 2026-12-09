"""Candidate lookup during entity resolution: the words that narrow the read, and the vetoes that still win.

The datastore proof that the narrowed read keeps every node that can match is in test_entity_datastore_evidence.
"""
import unittest
from unittest.mock import patch

from tests.runtime import configure_test_environment
configure_test_environment()

from app import entity_resolver as module
from app.entity_decisions import alias_revocations
from app.entity_policy import human_alias_record
from tests.test_entity_decisions import MemoryDecisions, MemoryGraph
from tests.test_entity_resolution_evidence import node
from tests.test_entity_review_closure import proofs, reviewed_entities

tokens = module.EntityResolver._candidate_tokens


class CandidateTokenTests(unittest.TestCase):
    def test_each_key_contributes_its_longest_word(self):
        self.assertEqual(tokens("Jane Doe", "Person", [], None, []), ["jane"])
        self.assertEqual(tokens("Doe, Jane", "Person", [], None, []), ["jane"])  # the key reorders the comma
        self.assertEqual(tokens("Dr. Alexandra Doe", "Person", [], None, []), ["alexandra"])  # the key drops the title

    def test_legal_forms_are_not_words_because_the_key_may_write_them_short(self):
        self.assertEqual(tokens("Example Incorporated", "Organization", [], None, []), ["example"])
        self.assertEqual(tokens("Acme Limited Liability Company", "Organization", [], None, []), ["acme"])
        self.assertIsNone(tokens("LLC", "Organization", [], None, []))

    def test_a_key_without_a_word_of_three_letters_reads_the_whole_label(self):
        for name in ("Li Wu", "J. R.", "李"):
            self.assertIsNone(tokens(name, "Person", [], None, []), name)

    def test_every_other_way_to_a_match_adds_its_own_word(self):
        reviewed = [{"decision": "merged", "provenance": "human_review", "identity_status": "active", "review_id": "r",
                     "review_method": "entity_review_api",
                     "left_identity": {"type": "Person", "canonical_name": "Katherine Brown"},
                     "right_identity": {"type": "Person", "canonical_name": "Kate Brown", "reviewed_names": ["Kit Brown"]}}]
        self.assertEqual(tokens("Kate Brown", "Person", [], None, reviewed), ["brown", "katherine"])
        self.assertEqual(tokens("Kate Brown", "Person", [], None, []), ["brown"])  # the review names another type
        self.assertEqual(tokens("Kate Brown", "Organization", [], None, reviewed), ["brown"])
        self.assertEqual(tokens("NES", "Organization", ["Network Entity Systems"], None, []), ["nes", "network"])
        proof = {"left_name": "NES", "right_name": "Nova Energy Services"}
        self.assertEqual(tokens("NES", "Organization", [], [proof, "not a proof"], []), ["nes", "services"])
        self.assertIsNone(tokens("NES", "Organization", [], [{"left_name": "", "right_name": "NES"}], []))


class ResolverLookupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.graph, self.decisions = MemoryGraph(), MemoryDecisions()
        self.graph.review_store = self.decisions
        self.resolver = module.EntityResolver()
        for item in (patch.object(module, "graph_store", self.graph), patch.object(module, "embeddings_store", self.decisions)):
            item.start()
            self.addCleanup(item.stop)

    async def test_resolution_asks_for_the_words_of_the_incoming_key(self):
        self.graph.nodes = {"a": node("a", "Example Assurance Company")}
        await self.resolver.resolve_organization("Example Assurance Company", 42)
        self.assertEqual(self.graph.candidate_requests, [("Organization", ["assurance"])])

    async def test_a_review_decision_between_two_resolutions_takes_effect_on_the_next(self):
        self.graph.nodes = {"a": node("a", "John Smith", "Person", [11]), "b": node("b", "John Smith", "Person", [22])}
        first = await self.resolver.resolve_person("John Smith", 33)
        self.assertEqual(self.graph.nodes[first]["resolution_status"], "ambiguous")
        await self.resolver.record_decision("a", "b", "split", review_method="entity_review_api")
        second = await self.resolver.resolve_person("John Smith", 34)
        self.assertEqual(self.graph.nodes[second]["resolution_status"], "isolated")
        self.assertEqual(len(self.graph.candidate_requests), 2)  # the second resolution read candidates and decisions again

    async def test_a_revoked_alias_still_blocks_a_node_that_has_a_reason_to_match(self):
        trusted = human_alias_record("Crystal Research", "Quartz Labs", "Organization", "review-1", review_method="entity_review_api")
        self.graph.nodes = {"a": node("a", "Crystal Research", alias_records=[trusted])}
        self.assertEqual(await self.resolver.resolve_organization("Quartz Labs", 11), "a")  # the alias alone binds
        revoked = node("old", "Crystal Research", alias_records=[
            {"alias": "Quartz Labs", "canonical_name": "Crystal Research", "type": "Organization", "status": "revoked"}])
        self.decisions.rows = alias_revocations(revoked)
        self.assertNotEqual(await self.resolver.resolve_organization("Quartz Labs", 12), "a")

    async def test_a_quarantined_alias_still_blocks_the_name_it_quarantines(self):
        quarantined = {"alias": "Alice Example", "canonical_name": "Alice Example", "type": "Person", "status": "quarantined"}
        self.graph.nodes = {"b": node("b", "Alice Example", "Person", alias_records=[quarantined])}
        self.assertNotEqual(await self.resolver.resolve_person("Alice Example", 11), "b")
        self.graph.nodes, self.decisions.rows = {"b": node("b", "Alice Example", "Person")}, []  # the ledger keeps the revocation
        self.assertEqual(await self.resolver.resolve_person("Alice Example", 12), "b")  # without the record, the name binds

    def test_a_denied_source_proof_vetoes_a_node_that_has_a_reason_to_match(self):
        trusted = human_alias_record("Cedar Analytics", "Willow Research", "Organization", "review-1", review_method="entity_review_api")
        candidate = node("a", "Cedar Analytics", alias_records=[trusted])
        source = "Cedar Analytics also known as Willow Research. That assertion is disputed."
        denied = proofs(reviewed_entities("Cedar Analytics", "Willow Research", source, status="denied", scope="disputed"))
        self.assertEqual({proof["status"] for proof in denied}, {"denied"})

        def match(identity_proofs):  # as if the source held no alias definition, which would block the match on its own
            return module.EntityResolver._match("Willow Research", "Organization", 11, source, candidate, [], [], False,
                                                source.casefold(), identity_proofs)[0]
        self.assertEqual(match(None), "verified_alias")
        self.assertEqual(match(denied), "")

if __name__ == "__main__":
    unittest.main()
