"""Record display names: the pure rule, and the guarantee that identity never reads it."""
import unittest
from unittest.mock import AsyncMock, patch

from tests.runtime import configure_test_environment
configure_test_environment()
from app import pipeline
from app.entity_bindings import DocumentBindings
from app.entity_decisions import entity_identity
from app.entity_policy import auto_merge_blocker, auto_merge_key
from app.record_names import RECORD_LABELS, record_description, record_display_name, record_label

COMPLETE = {
    "MedicalResult": ({"test_name": "LDL cholesterol", "value": "131", "unit": "mg/dL", "flag": "H",
                       "reference_range": "<100"}, "LDL cholesterol 131 mg/dL"),
    "FinancialItem": ({"type": "invoice", "amount": "1250.00", "currency": "USD", "date": "2026-01-05",
                       "reference_number": "INV-77"}, "Invoice INV-77 · 1250.00 USD · 2026-01-05"),
    "InsurancePolicy": ({"policy_number": "KT-9030", "coverage_type": "auto", "provider": "Bayview Mutual"},
                        "Policy KT-9030 · Auto"),
    "Contract": ({"type": "Lease", "effective_date": "2026-02-01", "expiration_date": "2027-02-01"},
                 "Lease · 2026-02-01"),
    "Address": ({"full_address": "12  Wharf Rd,\n Calder Bay 01234"}, "12 Wharf Rd, Calder Bay 01234"),
}


class DisplayNameRuleTests(unittest.TestCase):
    def test_each_record_label_names_itself_from_complete_fields(self):
        self.assertEqual(set(COMPLETE), set(RECORD_LABELS))
        for label, (props, expected) in COMPLETE.items():
            with self.subTest(label):
                self.assertEqual(record_display_name(label, props), expected)

    def test_missing_fields_fall_back_and_a_record_without_fields_has_no_name(self):
        cases = [
            ("MedicalResult", {"test_name": "A1c"}, "A1c"),
            ("MedicalResult", {"test_name": "A1c", "value": "None", "unit": ""}, "A1c"),
            ("MedicalResult", {"value": "7", "unit": "mg"}, "7 mg"),
            ("MedicalResult", {"test_name": "Combined VA Disability Rating", "value": "70%", "unit": "percent"},
             "Combined VA Disability Rating 70%"),
            ("FinancialItem", {"type": "invoice"}, "Invoice"),
            ("FinancialItem", {"amount": "40", "currency": "USD"}, "Financial item · 40 USD"),
            ("FinancialItem", {"type": "1040", "reference_number": "1040", "date": 2025}, "1040 · 2025"),
            ("FinancialItem", {"date": "2026-01-05"}, "Financial item · 2026-01-05"),
            ("InsurancePolicy", {"policy_number": "KT-9030"}, "Policy KT-9030"),
            ("InsurancePolicy", {"coverage_type": "dental", "provider": "Acme"}, "Dental · Acme"),
            ("InsurancePolicy", {"policy_number": "", "provider": "Department of Veterans Affairs"},
             "Policy · Department of Veterans Affairs"),
            ("Contract", {"effective_date": "2026-02-01"}, "Contract · 2026-02-01"),
            ("Contract", {"type": "Lease"}, "Lease"),
            ("Address", {"full_address": "  "}, ""),
            ("MedicalResult", {}, ""),
            ("FinancialItem", {"currency": "USD", "payment_status": "paid"}, ""),
            ("InsurancePolicy", {"premium": "50"}, ""),
            ("Contract", {"type": None, "effective_date": "None", "terms_summary": "x"}, ""),
        ]
        for label, props, expected in cases:
            with self.subTest(label=label, props=props):
                self.assertEqual(record_display_name(label, props), expected)

    def test_other_labels_and_odd_values_are_safe(self):
        self.assertEqual(record_display_name("Person", {"name": "Alex"}), "")
        self.assertEqual(record_display_name("MedicalResult", {"test_name": ["x"], "value": True}), "")
        self.assertEqual(len(record_display_name("Address", {"full_address": "x" * 500})), 200)
        self.assertEqual(record_label(["Searchable", "Contract"]), "Contract")
        self.assertEqual(record_label(["Person"]), "")

    def test_embedding_text_lists_every_field_the_record_has(self):
        text = record_description("MedicalResult", COMPLETE["MedicalResult"][0])
        self.assertEqual(text, "test name: LDL cholesterol; value: 131; unit: mg/dL; flag: H; reference range: <100")
        self.assertEqual(record_description("Person", {"name": "x"}), "")


class IdentityIsUntouchedTests(unittest.IsolatedAsyncioTestCase):
    """`display_name` is not `name`; no identity rule reads it."""

    def test_address_identity_uses_the_address_and_ignores_the_display_name(self):
        plain = {"uuid": "a", "full_address": "12 Wharf Road, Calder Bay 01234", "source_doc_ids": [1]}
        named = {**plain, "display_name": "Something else entirely"}
        self.assertEqual(auto_merge_key(named, "Address"), auto_merge_key(plain, "Address"))
        self.assertEqual(auto_merge_key(plain, "Address"), "12 wharf rd calder bay 01234")
        self.assertEqual(entity_identity({"properties": named, "labels": ["Address"]}),
                         entity_identity({"properties": plain, "labels": ["Address"]}))

    def test_same_display_name_never_makes_two_records_a_merge_pair(self):
        for label in ("InsurancePolicy", "MedicalResult", "Contract", "FinancialItem"):
            props = {"uuid": "x", "display_name": "Same name", "source_doc_ids": [1]}
            left = {"properties": props, "labels": [label], "relationships": []}
            right = {"properties": {**props, "uuid": "y", "source_doc_ids": [2]}, "labels": [label], "relationships": []}
            self.assertEqual(auto_merge_key(props, label), "")
            self.assertEqual(auto_merge_blocker(left, right, label, 2), "label")

    async def test_ingestion_writes_a_display_name_but_no_name_or_binding_and_embeds_after_the_document(self):
        created = []

        class Graph:
            async def create_node(self, label, props):
                created.append((label, props))
                return f"node-{len(created)}"

        resolve, embed = AsyncMock(), AsyncMock()
        batch = AsyncMock(side_effect=lambda texts: [[float(i)] for i in range(len(texts))])
        bindings = DocumentBindings(1, {}, "", None)
        token = pipeline._document_bindings.set(bindings)
        try:
            with patch.object(pipeline, "graph_store", Graph()), patch.object(pipeline, "_create_relationship", AsyncMock()), \
                    patch.object(pipeline.entity_resolver, "resolve", resolve), \
                    patch.object(pipeline.embeddings_store, "generate_embeddings", batch), \
                    patch.object(pipeline.embeddings_store, "store_entity_embedding", embed):
                fields = {"policy_number": "KT-9030", "coverage_type": "auto", "provider": "", "premium": ""}
                for _ in range(2):  # two records with one display name
                    await pipeline._attach("doc", "InsurancePolicy", fields, {"source_doc": 1})
                await pipeline._attach("doc", "Contract", {"type": "", "effective_date": ""}, {"source_doc": 1})
                embed.assert_not_awaited()  # a failed model call must not abort the write before the document's own vectors
                await pipeline._store_entity_embeddings(1, bindings)
        finally:
            pipeline._document_bindings.reset(token)
        self.assertEqual([props.get("display_name") for _, props in created], ["Policy KT-9030 · Auto"] * 2 + [None])
        self.assertTrue(all("name" not in props for _, props in created))
        self.assertEqual([call.args[0] for call in embed.await_args_list], ["node-1", "node-2"])  # a nameless Contract has no vector
        first = embed.await_args_list[0]
        self.assertEqual((first.args[1], first.kwargs["entity_type"], first.kwargs["embedding"]), ("Policy KT-9030 · Auto", "InsurancePolicy", [0.0]))
        self.assertIn("policy number: KT-9030", first.kwargs["content"])
        resolve.assert_not_awaited()  # no name-based identity lookup happens for a record

if __name__ == "__main__":
    unittest.main()
