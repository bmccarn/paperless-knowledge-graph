"""Quantity support from structurally bound original tables, never stitched quotes."""
import copy
import json
import unittest
from unittest.mock import AsyncMock, patch
from tests.runtime import configure_test_environment
configure_test_environment()
from app.answer_finalization import AnswerFinalizer, evidence_spans, validate_reference, value_mismatches, values_match
from app.strands_orchestrator import StrandsQueryOrchestrator
from tests.source_audit_fixtures import decision

TABLE = '| Charge USD | Credit USD | Balance USD |\n| --- | --- | --- |\n| 100 | 0 | 500 |'
MEASURE = '| Measurement | Result | Target |\n| --- | --- | --- |\n| Concentration mg/L | 12 | 4 |'


def pack(text, **metadata):
    return {'items': [dict(id='original', document_id=1, chunk_index=0, title='Original record',
        content=text, source_content=text, source_kind='ocr', **metadata)]}


def references(text, *, chunk_index=0):
    evidence = pack(text)
    evidence['items'][0]['chunk_index'] = chunk_index
    return [validate_reference({'span_id': span['span_id']}, [span])
            for span in evidence_spans(evidence, citation_safe=True)]


class StructuralQuantityTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_finalizer_accepts_structural_units_and_preserves_original_quote(self):
        for original, claim in ((TABLE, 'The record shows a charge of $100 USD and balance of $500 USD.'),
                                (MEASURE, 'The measured concentration is 12 mg/L.')):
            with self.subTest(claim=claim):
                evidence = pack(original)
                before = copy.deepcopy(evidence)
                spans = evidence_spans(evidence, citation_safe=True)
                auditor = StrandsQueryOrchestrator()
                auditor.enabled = True
                row = decision(references=[{'span_id': spans[0]['span_id']}])
                with patch.object(auditor, '_text_agent', AsyncMock(return_value=json.dumps({'assessments': [row]}))):
                    result = await AnswerFinalizer(auditor).finalize('What does the record show?', claim, evidence)
                self.assertTrue(result['finalization']['answer_verified'], result['claim_ledger'])
                self.assertEqual(evidence, before)
                self.assertEqual(result['claim_ledger']['claims'][0]['references'][0]['quote'], original)

    async def test_compact_currency_separator_survives_finalization(self):
        for symbol in ('$', '€', '£', 'USD ', 'CAD '):
            for separator in ('/', ' / '):
                with self.subTest(symbol=symbol, separator=separator):
                    original = f'Record limits: {symbol}200 per person{separator}{symbol}600 per event.'
                    claim = f'The record shows a limit of {symbol}600 per event.'
                    evidence = pack(original)
                    spans = evidence_spans(evidence, citation_safe=True)
                    auditor = StrandsQueryOrchestrator()
                    auditor.enabled = True
                    row = decision(references=[{'span_id': spans[0]['span_id']}])
                    with patch.object(auditor, '_text_agent', AsyncMock(return_value=json.dumps({'assessments': [row]}))):
                        result = await AnswerFinalizer(auditor).finalize('What limits does the record show?', claim, evidence)
                    self.assertTrue(result['finalization']['answer_verified'], result['claim_ledger'])
                    self.assertEqual(result['claim_ledger']['claims'][0]['references'][0]['quote'], original)

    def test_compact_currency_separator_preserves_sign_identity_and_token_boundaries(self):
        for separator in ('/', ' / '):
            refs = references('Charges: USD 200 each person' + separator + 'CAD -600 each event.')
            self.assertTrue(values_match('Charge: CAD -600.', refs))
            for claim in ('Charge: CAD 600.', 'Charge: CAD -601.', 'Charge: USD -600.', 'Charge: €600.'):
                self.assertFalse(values_match(claim, refs), claim)
        for original in ('Ratio: 12 mg/$600.', 'Identifier: ref/$600ABC.', 'Identifier: ref/$600_identifier.'):
            self.assertFalse(values_match('Charge: $600.', references(original)), original)
        self.assertFalse(values_match('Dose: 12 mg.', references('Dose: 12 mg/USD.')))

    def test_wrong_amount_sign_currency_and_scale_remain_rejected(self):
        refs = references(TABLE)
        self.assertTrue(values_match('Charge: $100 USD. Balance: $500 USD.', refs))
        for claim in ('Charge: $101 USD.', 'Charge: -$100 USD.', 'Charge: $100 CAD.', 'Charge: $0.1 USD.'):
            with self.subTest(claim=claim):
                self.assertFalse(values_match(claim, refs))
        self.assertFalse(values_match('Charge: 100 USD.', references(TABLE.replace('USD', '$'))))
        self.assertTrue(values_match('Charge: $100.', references(TABLE)))
        self.assertTrue(values_match('Length: 12 m.', references('| Length m |\n| --- |\n| 12 |')))

    def test_reduction_by_currency_requires_the_signed_change(self):
        debit = references("Record REF-72. Adjustment: -€18.50 EUR.")
        credit = references("Record REF-72. Adjustment: €18.50 EUR.")
        for claim in ("The adjustment reduces the fee on record REF-72 by €18.50 EUR.",
                      "The fee decreased by €18.50 EUR.", "The fee decreased by 18.50 EUR.",
                      "The fee decreased by EUR18.50.", "The adjustments reduce the fee by €18.50 EUR."):
            self.assertTrue(values_match(claim, debit), claim)
            self.assertFalse(values_match(claim, credit), claim)
        for claim in ("The adjustment increased the fee by €18.50 EUR.",
                      "The fee was reduced to €18.50 EUR.",
                      "The charge is €18.50 EUR.",
                      "The fee was never reduced by €18.50 EUR.",
                      "The fee did not decrease by €18.50 EUR.",
                      "The fee decreased and then increased by €18.50 EUR.",
                      "The fee decreased. A charge followed by €18.50 EUR.",
                      "The fee decreased by €18.50 EUR and a charge of €18.50 EUR applied.",
                      "The fee decreased by €18.50 USD."):
            self.assertFalse(values_match(claim, debit), claim)

    def test_reduction_by_a_measurement_preserves_sign_and_unit(self):
        refs = references("Recorded changes: -7 kg and 7 m.")
        self.assertTrue(values_match("The mass decreased by 7 kg.", refs))
        self.assertFalse(values_match("The length decreased by 7 m.", refs))
        self.assertFalse(values_match("The mass increased by 7 kg.", refs))
        self.assertTrue(values_match("The count decreased by 7.", references("Change: -7.")))
        self.assertFalse(values_match("The count decreased by 7.", references("Change: 7.")))

    def test_reduction_object_may_contain_names_numbers_and_modifiers(self):
        for obj in ("the Section 8 April balance", "Q2 operating costs", "the West Hall service fee",
                    "the tenant’s off-peak usage", "the quarterly charge on record B-42",
                    "the Red Oak fixed operating fee"):
            claim = f"The change reduces {obj} by 19%."
            for signed, expected in (("-19%", True), ("19%", False)):
                source = f"Field: {obj}. Change: {signed}."
                self.assertEqual(values_match(claim, references(source)), expected, claim)

    def test_adjective_and_negated_verb_never_supply_a_negative_change(self):
        refs = references("Adjustment: -19%.")
        for claim in ("The reduced seasonal fee varies by 19%.", "Their lower fee differs by 19%.",
                      "The change cannot lower the operating fee by 19%."):
            self.assertFalse(values_match(claim, refs), claim)

    def test_each_reduction_uses_its_own_object(self):
        for claim in ("The change reduced usage and lowered the regular fee by 19%.",
                      "This reduces the regular fee by 19%.", "A change that lowers the regular fee by 19%."):
            self.assertTrue(values_match(claim, references("Adjustment: -19%.")), claim)
            self.assertFalse(values_match(claim, references("Adjustment: 19%.")), claim)

    def test_reduction_object_cannot_cross_a_second_predicate(self):
        refs = references("Adjustment: -19%.")
        for phrase in ("usage and raised rates", "fees or increased costs", "use but prices rose",
                       "usage when demand grew", "fees if prices rise", "costs while rates fall",
                       "costs that increased", "fees were increased", "fees rose", "usage was charged",
                       "fees, charges rose", "fees; charges rose", "fees: charges rose", "fees. Charges rose",
                       "fees! Charges rose", "fees? Charges rose", "fees\ncharges rose",
                       "the total current projected annual long term North Hall operating fee"):
            self.assertFalse(values_match(f"The change reduced {phrase} by 19%.", refs), phrase)

    def test_cropped_quote_cannot_reverse_a_negated_change(self):
        original = "The charge was never reduced by €18.50 EUR."
        span, = evidence_spans(pack(original))
        identity = {key: span[key] for key in ("span_id", "evidence_id", "document_id")}
        ref = validate_reference({**identity, "quote": "reduced by €18.50 EUR."}, [span])
        self.assertIsNotNone(ref)
        self.assertFalse(values_match("Adjustment: -€18.50 EUR.", [ref]))
        self.assertFalse(values_match("The fee decreased by €18.50 EUR.", [ref]))
        claim = "The fee decreased by €18.50 EUR."
        self.assertTrue(values_match(claim, references(claim)))

    def test_unsigned_prose_cannot_supply_an_explicit_negative(self):
        original = "The charge decreases by €18.50 EUR if the proposal passes."
        self.assertFalse(values_match("The recorded balance was -€18.50 EUR.", references(original)))
        self.assertFalse(values_match("The recorded balance was -€18.50 EUR.", references(
            original + " Another balance was -18.50 GBP.")))

    def test_result_and_unit_columns_bind_within_one_complete_row(self):
        source = ("| Metric | Units | Reference | Result |\n| --- | --- | --- | --- |\n"
                  "| Alpha | kg | 8 - 10 | 12 |\n| Beta | ng/dL | 2 - 6 | −4 |")
        refs = references(source)
        for claim in ("Alpha was 12 kg.", "Beta was -4 ng/dL."):
            self.assertTrue(values_match(claim, refs), claim)
        for claim in ("Alpha was 12 ng/dL.", "Beta was -4 kg.", "Beta was 4 ng/dL.",
                      "Alpha was 8 kg.", "Beta was 2 ng/dL.", "Beta was -4 ng."):
            self.assertFalse(values_match(claim, refs), claim)
        for altered in (source.replace("Result |", "Target |"), source.replace("Reference |", "Result |"),
                        source.replace("Reference |", "Unit |"), source.replace("ng/dL |", "ng/dL (scaled) |"),
                        source.replace("Beta |", "Beta kg |")):
            self.assertFalse(values_match("Beta was -4 ng/dL.", references(altered)), altered)
        self.assertFalse(values_match("Alpha was 12 kg.", references(source, chunk_index=1)))

    def test_distinct_measurement_columns_share_only_their_own_rows_unit(self):
        for before, after in (("Before", "After"), ("Initial", "Final"), ("Prior", "Current"),
                              ("Observed", "Measured"), ("Reading", "Actual"), ("Mean", "Measured value")):
            source = (f"| Units | {before} | Target | {after} |\n| --- | --- | --- | --- |\n"
                      "| kg | 11 | 31 | -13 |\n| cm | 17 | 37 | 23 |")
            reordered = ("| Metric | " + before + " | Units | " + after + " |\n| --- | --- | --- | --- |\n"
                         "| Mass | 11 | kg | -13 |\n| Length | 17 | cm | 23 |")
            self.assertTrue(values_match("11 kg", references(reordered)), before)
            refs = references(source)
            for claim in ("11 kg", "-13 kg", "17 cm", "23 cm"):
                self.assertTrue(values_match(claim, refs), (before, after, claim))
            for claim in ("11 cm", "23 kg", "13 kg", "31 kg", "37 cm"):
                self.assertFalse(values_match(claim, refs), (before, after, claim))
            self.assertFalse(values_match("11 kg", references(source, chunk_index=1)))

    def test_row_label_after_the_unit_column_keeps_its_scale_and_unit_checks(self):
        for label in ("Distance in thousands", "Distance kg", "Distance cm per minute"):
            source = ("| Before | Units | Metric | After |\n| --- | --- | --- | --- |\n"
                      f"| 18 | cm | {label} | 29 |")
            self.assertFalse(values_match("29 cm", references(source)), label)

    def test_measurement_unit_does_not_replace_independent_column_units(self):
        source = ("| Item | Reading (cm) | Units | Cost (EUR) | Target (cm) |\n"
                  "| --- | --- | --- | --- | --- |\n| Frame | 11 | cm | 47 | 31 |")
        refs = references(source)
        self.assertTrue(values_match("Reading: 11 cm. Cost: 47 EUR.", refs))
        for claim in ("11 EUR", "47 cm", "31 cm"):
            self.assertFalse(values_match(claim, refs), claim)

    def test_unit_column_rejects_comparators_ambiguity_and_scale(self):
        source = "| Metric | Before | After | Units |\n| --- | --- | --- | --- |\n| Width | 11 | 13 | cm |"
        for heading in ("Reference", "Range", "Target", "Limit", "Threshold", "Actual limit",
                        "Measured reference range", "After (thousands)", "After (kg)", "Before"):
            self.assertFalse(values_match("13 cm", references(source.replace("After", heading))), heading)
        for unit in ("", "cm or kg", "cm (thousands)", "10 cm"):
            self.assertFalse(values_match("13 cm", references(source.replace("| cm |", f"| {unit} |"))), unit)
        self.assertFalse(values_match("13 cm", references(source.replace("Metric", "Unit"))))
        self.assertFalse(values_match("13 cm", references(source.replace("Width | 11", "Width kg | 11"))))
        self.assertFalse(values_match("13 cm", references(source.replace("| 11 | 13 |", "| 13 |"))))

    def test_currency_and_percent_require_a_local_unscaled_label(self):
        def matches(claim, source, quote=None):
            fields = {}
            span, = evidence_spans(pack(source), citation_safe=True, fields_by_evidence=fields)
            identity = {key: span[key] for key in ("span_id", "evidence_id", "document_id")}
            ref = validate_reference({**identity, "quote": source if quote is None else quote}, [span])
            self.assertIsNotNone(ref)
            return not value_mismatches(claim, [ref], fields_by_evidence=fields)

        field = "Reserve: €84. Allowance (EUR): 0.00."
        self.assertTrue(matches("The allowance was €0.00.", field))
        self.assertTrue(matches("The allowance was 0 EUR.", field))
        for source in ("Reserve: €84. Allowance: 0.00.", "Allowance (EUR): 12. Count: 0.",
                       "Allowance (EUR):\nCount: 0.", "Allowance in thousands (EUR): 0.00.",
                       "Allowance (EUR): 0.00 per hour.", "Allowance (EUR): 0.00 USD."):
            self.assertFalse(matches("The allowance was €0.", source), source)
        for source in ("```\nAllowance (EUR): 0.00.\n```", "<pre>\nAllowance (EUR): 0.00.\n</pre>"):
            self.assertFalse(matches("The allowance was €0.", source), source)
        for source in ("Allowance in thousands (EUR): 0.00.", "Allowance (EUR): 0.00 per hour."):
            self.assertFalse(matches("The allowance was €0.", source, "(EUR): 0.00"))
        table = "| Item | Change (%) | Fee (CAD) |\n| --- | --- | --- |\n| Alpha | -2 | 0.00 |"
        self.assertTrue(values_match("The change was -2% and the fee was $0.00.", references(table)))
        self.assertFalse(values_match("The change was 2%.", references(table)))
        self.assertFalse(values_match("The fee was $2.", references(table)))

    def test_compact_prose_quantities_keep_unit_obligations(self):
        for claim, source in (('Dose: 12mg.', 'Dose: 12 mg.'), ('Rate: 12%.', 'Rate: 12 percent.'),
                              ('Amount: 100 USD.', 'Amount: USD 100.')):
            if '%' in claim:
                # No percent-symbol/name conversion was introduced.
                self.assertFalse(values_match(claim, references(source)))
            else:
                self.assertTrue(values_match(claim, references(source)), (claim, source))
        self.assertFalse(values_match('Dose: 12mg.', references('Amount: 12 USD.')))

    def test_compound_units_are_not_prefixes_or_conversions(self):
        refs = references(MEASURE)
        self.assertTrue(values_match('Concentration: 12 mg/L.', refs))
        for claim in ('Concentration: 12 mg.', 'Concentration: 12 mg/dL.', 'Concentration: 0.012 g/L.'):
            self.assertFalse(values_match(claim, refs), claim)
        self.assertFalse(values_match('Concentration: 12 mg/L.', references('Concentration: 12 mg/L/min.')))
        self.assertFalse(values_match('Value: 12 mgⁿ.', references('Value: 12 USD.')))
        conflict = '| Measurement | Result mg/L/min |\n| --- | --- |\n| Concentration mg/L | 12 |'
        self.assertFalse(values_match('Concentration: 12 mg/L.', references(conflict)))

    def test_unrecognized_compound_is_retained_as_an_exact_requirement(self):
        self.assertFalse(values_match('Concentration: 12 mg/L/min.', references('The value is 12 USD.')))
        self.assertTrue(values_match('Concentration: 12 mg/L/min.', references('Concentration: 12 mg/L/min.')))
        for unit in ('mg/L²', 'mg/L^2', 'mg/L2', 'mg/L22X', 'mg/L²x', 'mg/Lé', 'mg/L\u0301', 'mg/Le\u0301', 'mg/L_foo', 'mg/L·s', 'mg/L⋅s', 'mg/L×s', 'mg_foo', 'mg\u0301', 'mg∙s', 'mg‿s', 'mg½', 'mgⅣ', 'mgⁿ'):
            self.assertFalse(values_match('Concentration: 12 mg/L.', references('Concentration: 12 ' + unit + '.')))
            self.assertFalse(values_match('Concentration: 12 ' + unit + '.', references('Concentration: 12 mg/L.')))
            self.assertTrue(values_match('Concentration: 12 ' + unit + '.', references('Concentration: 12 ' + unit + '.')))
            table = '| Concentration ' + unit + ' |\n| --- |\n| 12 |'
            if unit in {'mg/L²', 'mg/L^2', 'mg/L2'}:
                self.assertTrue(values_match('Concentration: 12 ' + unit + '.', references(table)))

    def test_currency_prefix_signs_remain_amounts(self):
        for sign in ('-', '+'):
            source = 'Amount: ' + sign + '100 USD.'
            claim = 'Amount: ' + sign + '$100 USD.'
            self.assertTrue(values_match(claim, references(source)), claim)
            table = '| Amount USD |\n| --- |\n| ' + sign + '100 |'
            self.assertTrue(values_match(claim, references(table)), table)
        self.assertFalse(values_match('Amount: -$100 USD.', references('Amount: 100 USD.')))

    def test_currency_identifiers_do_not_supply_amounts(self):
        for unit in ('$', 'USD '):
            for suffix in ('ABC', '_identifier'):
                source = 'Identifier: ' + unit + '100' + suffix + '. Count: 100.'
                self.assertFalse(values_match('Amount: ' + unit + '100.', references(source)), source)

    def test_multiple_unit_labels_are_ambiguous_and_normal_words_are_not_units(self):
        ambiguous = '| Charge USD CAD |\n| --- |\n| 100 |'
        self.assertFalse(values_match('Charge: 100 CAD.', references(ambiguous)))
        for label in ('sample', 'mass', 'height'):
            table = '| Item | Amount USD |\n| --- | --- |\n| ' + label + ' | 100 |'
            self.assertTrue(values_match('Amount: 100 USD.', references(table)), label)

    def test_complete_table_rows_survive_adjacent_unstructured_rows(self):
        source = MEASURE + '\nTreatment plan: target is not an observed result.'
        self.assertTrue(values_match('Concentration: 12 mg/L.', references(source)))
        for invalid in ('| Missing row | 99 |', 'Unstructured 99 mg/L'):
            table = MEASURE + '\n' + invalid
            self.assertTrue(values_match('Concentration: 12 mg/L.', references(table)), invalid)
            # Explicit prose quantities remain existing prose evidence; incomplete
            # numeric cells must never inherit the valid row's unit or a missing cell.
            if invalid != 'Unstructured 99 mg/L':
                self.assertFalse(values_match('Concentration: 99 mg/L.', references(table)), invalid)
        heading, row = MEASURE.rsplit('\n', 1)
        for rows in (['| Incomplete | 99 |', row], [row, '| Incomplete | 99 |', row]):
            self.assertTrue(values_match('Concentration: 12 mg/L.', references(heading + '\n' + '\n'.join(rows))))

    def test_numeric_inequality_cells_preserve_only_the_measured_quantities(self):
        for comparator in ("< 5.75", "> 5.75", "<= 5.75", ">= 5.75", "<5.75", ">+5.75"):
            source = ("| Quantity | Reading | Threshold | Units |\n| --- | --- | --- | --- |\n"
                      f"| Mass | 2.25 | {comparator} | kg |\n| Length | 9 | 16 | cm |")
            refs = references(source)
            self.assertTrue(values_match("2.25 kg and 9 cm", refs), comparator)
            for claim in ("5.75 kg", "16 cm", "2.25 cm", "9 kg"):
                self.assertFalse(values_match(claim, refs), (claim, comparator))
        table = "| Reading (kg) | Limit (kg) |\n| --- | --- |\n| 8 | <0.50 |\n| 9 | 5 |"
        self.assertTrue(values_match("8 kg and 5 kg and < 0.50 kg", references(table)))
        self.assertFalse(values_match("0.50 kg", references(table)))

    def test_tags_code_and_partial_comparator_syntax_block_table_inheritance(self):
        for markup in ("<pre>", "</pre>", "<table>", "<span>", "<a href='x'>", "<tag/>",
                       "<!--", "<https://example.org>", "<1>", "> 3 extra", "<1 <2", "`<1`", r"\<1"):
            source = ("| Quantity | Reading | Limit | Units |\n| --- | --- | --- | --- |\n"
                      f"| A | 17 | <3 | kg |\n| B | 29 | {markup} | kg |")
            self.assertFalse(values_match("17 kg", references(source)), markup)

    def test_continuation_needs_bound_original_and_complete_cited_field_or_table(self):
        from app.embeddings import chunk_text
        from app.source_text import bind_document_context
        prefix = "".join(f"Recorded entry {i} ended here.\n" for i in range(200))
        table = "| Metric | Reading | Limit | Unit |\n| --- | --- | --- | --- |\n| Mass | 7 | > 8 | kg |"
        original = prefix + "\n" + table + "\n\nService allowance (EUR): 3.50."
        chunks = chunk_text(original, include_table_headers=False)
        chunk = chunks[-1]
        self.assertIn(table, chunk)
        self.assertGreater(len(chunks), 1)
        evidence = pack(chunk)
        item = evidence["items"][0]
        item["chunk_index"] = len(chunks) - 1

        def matches(claim, quote=None):
            fields = {}
            span, = evidence_spans(evidence, citation_safe=True, fields_by_evidence=fields)
            identity = {key: span[key] for key in ("span_id", "evidence_id", "document_id")}
            ref = validate_reference({**identity, "quote": span["content"] if quote is None else quote}, [span])
            self.assertIsNotNone(ref)
            return not value_mismatches(claim, [ref], fields_by_evidence=fields)

        self.assertFalse(matches("7 kg"))
        self.assertFalse(matches("3.50 EUR"))
        bind_document_context(item, original)
        self.assertTrue(matches("7 kg"))
        self.assertTrue(matches("3.50 EUR"))
        self.assertFalse(matches("8 kg"))
        self.assertFalse(matches("7 kg", "| Mass | 7 | > 8 | kg |"))
        self.assertFalse(matches("3.50 EUR", "(EUR): 3.50."))
        item["source_context"]["start"] += 1
        self.assertEqual(evidence_spans(evidence), [])

    def test_skipped_markup_cannot_make_literal_rows_into_quantities(self):
        for tag in ('script', 'style', 'textarea', 'pre'):
            table = '| Amount USD |\n| --- |\n| 100 |\n| <' + tag + '> |\n| 999 |\n| </' + tag + '> |'
            self.assertFalse(values_match('Amount: 999 USD.', references(table)), tag)
        table = '| Amount USD |\n| --- |\n| ` |\n| 999 |\n| ` |'
        self.assertFalse(values_match('Amount: 999 USD.', references(table)))

    def test_split_or_unknown_context_does_not_authorize_table_inheritance(self):
        header, row = TABLE.rsplit('\n', 1)
        self.assertFalse(values_match('Charge: 100 USD.', references(header) + references(row)))
        self.assertFalse(values_match('Charge: 100 USD.', references(TABLE, chunk_index=1)))
        self.assertFalse(values_match('Charge: 100 USD.', references('Currency USD.\n| Charge |\n| --- |\n| 100 |')))

    def test_scaled_conflicting_and_ragged_tables_remain_unavailable(self):
        invalid = [TABLE.replace('Charge USD', label) for label in
                   ('Charge USD (thousands)', 'Charge thousands USD', 'Charge USD ×10³', 'Charge K USD', 'Charge M USD')]
        invalid += ['| Measurement USD | Amount CAD |\n| --- | --- |\n| Balance USD | 100 |',
                    '| Charge USD | Balance USD |\n| --- | --- |\n| 100 |']
        for source in invalid:
            self.assertFalse(values_match('Charge: 100 USD.', references(source)), source)

    def test_literal_tables_cannot_gain_structure_when_quote_is_clipped(self):
        for start, end in (('```text\n', '\n```'), ('<pre>\n', '\n</pre>')):
            source = start + ('literal text\n' * 400) + TABLE + end
            refs = references(source)
            clipped = [ref for ref in refs if TABLE in ref['quote']]
            self.assertTrue(clipped)
            self.assertTrue(all(start.strip() not in ref['quote'] for ref in clipped))
            self.assertFalse(values_match('Charge: 100 USD.', clipped))

    def test_unicode_separators_cannot_shift_certified_original_table_ranges(self):
        literal = '| Charge USD |\n| --- |\n| 100 |'
        actual = '| Value |\n| --- |\n| 500 |'
        for separator in ('\u2028', '\x85', '\v', '\f', '\u2029'):
            source = ('intro' + separator + separator.join(['x'] * 5)) + '\n```text\n' + literal + '\n```\n\n' + actual
            self.assertFalse(values_match('Charge: 100 USD.', references(source)), repr(separator))
        for newline in ('\r\n', '\r', '\n'):
            source = TABLE.replace('\n', newline)
            self.assertTrue(values_match('Charge: 100 USD.', references(source)))

    def test_long_unit_like_identifiers_have_bounded_parsing(self):
        import subprocess
        import sys
        script = "from app.source_quantities import _label_unit, table_quantities; " \
                 "labels=['Concentration mg'+'1'*10000+'X', 'm'+'²'*10000+'x']; " \
                 "assert all(_label_unit(label) is None for label in labels); " \
                 "table='| Item | Amount USD |\\n| --- | --- |\\n| '+labels[0]+' | 100 |'; " \
                 "table_quantities(table, [[0,len(table)]])"
        result = subprocess.run([sys.executable, '-c', script], capture_output=True, timeout=2)
        self.assertEqual(result.returncode, 0, result.stderr.decode())

    def test_unicode_negative_table_value_preserves_sign(self):
        source = '| Charge USD |\n| --- |\n| −100 |'
        self.assertTrue(values_match('Charge: -100 USD.', references(source)))
        self.assertFalse(values_match('Charge: 100 USD.', references(source)))

    async def test_table_quantities_cannot_override_semantic_role_rejection(self):
        auditor = StrandsQueryOrchestrator()
        auditor.enabled = True
        spans = evidence_spans(pack(MEASURE), citation_safe=True)
        row = decision(references=[{'span_id': spans[0]['span_id']}])
        row['checks']['predicate'] = 'contradicted'
        with patch.object(auditor, '_text_agent', AsyncMock(return_value=json.dumps({'assessments': [row]}))):
            result = await AnswerFinalizer(auditor).finalize('What was measured?', 'The measured concentration is 4 mg/L.', pack(MEASURE))
        self.assertFalse(result['finalization']['answer_verified'])
        self.assertIn('semantic_predicate', result['claim_ledger']['claims'][0]['rejection_reasons'])

    def test_multiline_negation_unbound_continuation_adjectival_lower_and_literal_magnitude(self):
        # S1: Soft line break preserves negation before reduction verb.
        self.assertFalse(values_match("The fee decreased by 19%.", references("The fee did not\ndecrease by 19%.")))
        # S2: Unbound continuation start is treated as clipped.
        self.assertFalse(values_match("The fee decreased by 19%.", references("decrease by 19%.", chunk_index=1)))
        # S3: Comparative adjective "Lower" with another verb cannot supply -19%.
        for phrase in ("Lower rates raise revenue by 19%.", "Reduced rates boost revenue by 19%.",
                       "Even lower rates outpace inflation by 19%."):
            self.assertFalse(values_match(phrase, references("Adjustment: -19%.")), phrase)
            self.assertFalse(values_match("The fee decreased by 19%.", references(phrase)), phrase)
        self.assertTrue(values_match("The carrier will lower rates by 19%.", references("Adjustment: -19%.")))
        self.assertTrue(values_match("The adjustments lower the fee by 19%.", references("Adjustment: -19%.")))
        # Sentence-aligned quotes and bound continuations keep verbal reductions; mid-clause crops stay clipped.
        doc = "Summary of changes. The fee decreased by 19%."
        span, = evidence_spans(pack(doc), citation_safe=True)
        sent_ref = validate_reference({'span_id': span['span_id'], 'evidence_id': span['evidence_id'],
                                       'document_id': span['document_id'], 'quote': 'The fee decreased by 19%.'}, [span])
        self.assertTrue(values_match("The fee decreased by 19%.", [sent_ref]))
        neg_doc = "The fee did not\ndecrease by 19%."
        neg_span, = evidence_spans(pack(neg_doc), citation_safe=True)
        neg_ref = validate_reference({'span_id': neg_span['span_id'], 'evidence_id': neg_span['evidence_id'],
                                      'document_id': neg_span['document_id'], 'quote': 'decrease by 19%.'}, [neg_span])
        self.assertFalse(values_match("The fee decreased by 19%.", [neg_ref]))

        # S8: Verbal reduction keeps literal magnitude so noun-form claim passes while explicit negative still fails.
        refs = references("The fee decreased by 19%.")
        self.assertTrue(values_match("The fee reduction was 19%.", refs))
        self.assertTrue(values_match("The fee decreased by 19%.", refs))
        self.assertFalse(values_match("The recorded balance was -19%.", refs))

    def test_multiline_field_continuation_and_table_comparator_row_and_blank_unit_edge_cases(self):
        # S4: Soft-wrapped field continuation prevents certifying an unqualified field.
        fields = {}
        span, = evidence_spans(pack("Service rate (EUR): 5\nper hour"), citation_safe=True, fields_by_evidence=fields)
        ref = validate_reference({'span_id': span['span_id'], 'evidence_id': span['evidence_id'],
                                  'document_id': span['document_id'], 'quote': span['content']}, [span])
        self.assertTrue(bool(value_mismatches("The rate was 5 EUR.", [ref], fields_by_evidence=fields)))

        # S5: First-column Reference comparator cell does not block Result inheriting Units.
        ref_first = "| Reference | Result | Units |\n| --- | --- | --- |\n| 1–7 kg | 8 | kg |"
        self.assertTrue(values_match("The result was 8 kg.", references(ref_first)))
        self.assertFalse(values_match("The result was 1 kg.", references(ref_first)))

        # S6: Comparator-bound Result cell supports exact operator match only.
        bound_table = "| Test | Result | Reference | Units |\n| --- | --- | --- | --- |\n| HbA1c | < 5.7 | < 5.7 | % |"
        bound_refs = references(bound_table)
        self.assertTrue(values_match("HbA1c was < 5.7%.", bound_refs))
        self.assertTrue(values_match("HbA1c was <5.7%.", bound_refs))
        for bad in ("HbA1c was 5.7%.", "HbA1c was > 5.7%.", "HbA1c was <= 5.7%."):
            self.assertFalse(values_match(bad, bound_refs), bad)
        # Tables without a Units column keep explicit comparator-named columns (e.g., Limit (USD)).
        plan_limits = "| Plan | Limit (USD) |\n| --- | --- |\n| Pro | 100 |"
        self.assertTrue(values_match("The Pro limit is 100 USD.", references(plan_limits)))
        # In a Units-column table, comparator columns (Limit) never inherit Units even with an operator.
        limit_with_units = "| Metric | Reading | Limit | Units |\n| --- | --- | --- | --- |\n| Mass | 8 | <0.50 | kg |"
        self.assertTrue(values_match("The reading was 8 kg.", references(limit_with_units)))
        self.assertFalse(values_match("The limit was < 0.50 kg.", references(limit_with_units)))
        # Arrow syntax "->" is not misread as ">" comparator.
        gt_table = "| Test | Result | Units |\n| --- | --- | --- |\n| Level | > 5 | % |"
        self.assertFalse(values_match("x -> 5%", references(gt_table)))

        # S7: Blank Units cell does not block an independent explicit-unit column.
        blank_unit = "| Item | Reading | Units | Cost (EUR) |\n| --- | --- | --- | --- |\n| Frame | 11 |  | 47 |"
        blank_refs = references(blank_unit)
        self.assertTrue(values_match("Cost: 47 EUR.", blank_refs))
        self.assertFalse(values_match("Reading: 11 EUR.", blank_refs))
