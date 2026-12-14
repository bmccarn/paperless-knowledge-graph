"""Human identity selection and preview policy on synthetic graph snapshots."""
import json
import unittest

from tests.runtime import configure_test_environment
configure_test_environment()

from app.entity_decisions import EntityMergeProhibited, entity_identity
from app.entity_policy import EXPLICIT_REVIEW_METHOD, human_alias_record
from app.graph import selection_flags
from app.identity_review import alias_change, can_review, review_selection, subjects, suggestions


def record(uid, name, kind="Person", **props):
    return {"labels": [kind], "props": {"uuid": uid, "name": name, **props}}


def selection(*rows):
    return subjects({"nodes": list(rows), "edges": []}, [row["props"]["uuid"] for row in rows])


class IdentityReviewTests(unittest.TestCase):
    def test_preview_flags_conflicts_between_duplicates_even_if_primary_has_no_identifiers(self):
        image = {"nodes": [record("a", "Rowan Vale", identity_hints=[]),
                           record("b", "Rowan M Vale", identity_hints=["one"]),
                           record("c", "Rowan Vale", identity_hints=["two"])], "edges": []}
        flags, conflicts = selection_flags(image, "a")
        self.assertIn("different_identity_hints", flags)
        self.assertEqual(conflicts, {"a": set(), "b": set(), "c": {"different_identity_hints"}})

    def test_preview_marks_only_records_that_differ_from_the_chosen_primary(self):
        common = dict(identity_hints=["one"], policy_number="P0001", role="Clerk")
        rows = [record(uid, "Rowan Vale", **common) for uid in ("a", "b", "c")]
        rows.insert(0, record("0", "Rowan Vale", identity_hints=["two"], policy_number="P0002", role="Director"))
        image = {"nodes": rows, "edges": []}
        flags, conflicts = selection_flags(image, "b")
        self.assertEqual(set(flags), {"conflicting_identifiers", "different_identity_hints",
                                      "scalar_clash:policy_number", "scalar_clash:role"})
        self.assertEqual(conflicts, {"a": set(), "b": set(), "c": set(), "0": set(flags)})
        _, changed = selection_flags(image, "0")
        self.assertEqual(changed, {"a": set(flags), "b": set(flags), "c": set(flags), "0": set()})

    def test_selection_rejects_ambiguous_documents_types_and_unnamed_records(self):
        first = record("a", "Rowan Vale")
        for invalid in (first, record("b", "Rowan", "Organization"), record("b", "File", "Document"),
                        record("b", "File", paperless_id=42), record("b", " "), record("b", "Unsupported", "Other"),
                        record("b", "Merged", entity_type="Organization"), {**first, "labels": ["Person", "Other"]}):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                selection(first, invalid)
        with self.assertRaises(ValueError):
            subjects({"nodes": [first], "edges": []}, ["a", "missing"])
        for kind in ("Person", "Organization", "DocumentRef", "Contract", "Location", "Product"):
            self.assertTrue(can_review([kind], first["props"]))
        with self.assertRaises(ValueError):
            review_selection(selection(first), [])

    def test_suggestions_rank_shared_evidence_and_keep_conflicting_middle_names_apart(self):
        target = selection(record("a", "Rowan Morgan Vale", source_doc_ids=[3, 9], aliases=["Rowan Wood"]))["a"]
        names = [("b", "Vale, Rowan M.", [3, 9]), ("c", "Rowan Mira Vale", [9]),
                 ("d", "Rowan Cedar", [9]), ("e", "Rowan Stone", []), ("f", "Rowan Vale", [3, 3]),
                 ("g", "Rowan Wood", []), ("h", "Rowan Morgan Vale", []), ("i", "Rowan M Vale", [3]),
                 ("j", "Rowan M Vale", [3]), ("k", "Rowan Morgan Vale", [3])]
        rows = [{"uuid": uid, "name": name, "docs": docs} for uid, name, docs in names]
        rows[-1]["status"] = "isolated"
        results = suggestions(target, rows, [{"decision": "ignore", "left_uuid": "a", "right_uuid": "j"}])
        self.assertEqual([item["uuid"] for item in results], ["h", "b", "i", "f", "d", "g"])
        self.assertEqual(results[1]["shared"], [3, 9])
        self.assertEqual(results[3]["documents"], 1)
        self.assertEqual(results[4]["reason"], "Same first name and shared document")
        self.assertEqual(results[-1]["reason"], "Unverified alternate name")
        self.assertEqual(suggestions(target, list(reversed(rows)), [{"decision": "ignore", "left_uuid": "j",
                                                                      "right_uuid": "a"}]), results)
        target["properties"]["alias_records"] = [json.dumps(human_alias_record(
            "Rowan Morgan Vale", "Rowan Wood", "Person", "previous", review_method=EXPLICIT_REVIEW_METHOD))]
        confirmed = suggestions(target, rows, [])[1]
        self.assertEqual((confirmed["uuid"], confirmed["reason"]), ("g", "Confirmed alternate name"))

    def test_confirm_checks_other_reviewed_aliases_and_normalized_vetoes(self):
        target = selection(record("a", "Rowan Vale"))["a"]
        trusted = human_alias_record("Pat Wood", "Rowan Pine", "Person", "old", review_method=EXPLICIT_REVIEW_METHOD)
        candidates = [{"name": "Pat Wood", "uuid": "b", "alias_records": [json.dumps(trusted)]}]
        with self.assertRaises(EntityMergeProhibited):
            alias_change(target, [], "Pine, Rowan", "confirm", "a1", candidates)
        veto = {"decision": "split", "left_uuid": "a", "right_uuid": "previous",
                "left_identity": entity_identity(target),
                "right_identity": entity_identity({"name": "Rowan M. Pine", "entity_type": "Person"})}
        with self.assertRaises(EntityMergeProhibited):
            alias_change(target, [veto], "Pine, Rowan M", "confirm", "a1", [])
        self.assertEqual(suggestions(target, [{"name": "Pine, Rowan M", "uuid": "new", "docs": [1],
                                               "aliases": ["Rowan Vale"]}], [veto]), [])

    def test_blocked_aliases_and_isolated_members_cannot_enter_a_group(self):
        first, second = record("a", "Rowan Vale"), record("b", "Rowan West")
        blocked = {"type": "Person", "canonical_name": "Rowan Vale", "alias": "Rowan Pine", "status": "revoked"}
        first["props"]["alias_records"] = [json.dumps(blocked)]
        for third in (record("c", "Pine, Rowan"), record("c", "Rowan Stone", resolution_status="isolated"),
                      record("c", "Rowan Stone", resolution_status="quarantined")):
            with self.subTest(third=third), self.assertRaises(EntityMergeProhibited):
                review_selection(selection(first, second, third), [])
        self.assertEqual(review_selection(selection(first, second), [])[1], [])
