import asyncio
import copy
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from openai import APIStatusError, RateLimitError

from tests.runtime import configure_test_environment
configure_test_environment()
from app import query
from app.query_quality import heuristic_plan


class QueryPathTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.engine = object.__new__(query.QueryEngine)

    def test_later_queries_preserve_best_chunk_scores_and_graph_discovery_without_mutating_inputs(self):
        first = {'vector_results': [{'document_id': 1, 'similarity': .1}, {'document_id': 2, 'similarity': .8}],
                 'keyword_results': [{'document_id': 1, 'rank_score': .2}]}
        next_round = {'vector_results': [{'document_id': 1, 'similarity': .9},
                                         {'document_id': 2, 'similarity': .1, '_source': 'graph_driven'}],
                      'keyword_results': [{'document_id': 1, 'rank_score': 1.0},
                                          {'document_id': 1, 'chunk_index': 1, 'rank_score': .7}]}
        original = copy.deepcopy((first, next_round))
        for left, right in ((first, next_round), (next_round, first)):
            merged = self.engine._merge_context(left, right)
            self.assertEqual([r['similarity'] for r in merged['vector_results']], [.9, .8])
            self.assertEqual(merged['vector_results'][1]['_source'], 'graph_driven')
            self.assertEqual([r['rank_score'] for r in merged['keyword_results']], [1., .7])
            self.assertEqual((first, next_round), original)

    def test_sources_retain_the_reranked_excerpt_and_document_order(self):
        chunks = [{'document_id': 7, 'chunk_index': 0, 'content': 'Superseded schedule', 'similarity': .95},
                  {'document_id': 7, 'chunk_index': 1, 'content': 'Orchid premium', 'similarity': .6},
                  {'document_id': 2, 'content': 'Other schedule', 'similarity': .85}]
        sources = self.engine._build_sources({'vector_results': chunks}, 'Orchid premium')
        self.assertEqual([r['document_id'] for r in sources], [7, 2])
        self.assertEqual(sources[0]['excerpt'], 'Orchid premium')
        self.assertEqual(sources[0]['excerpt_count'], 2)
        self.assertAlmostEqual(sources[0]['similarity'], .7 * .6)

    def test_document_boosts_need_complete_terms(self):
        for question, kind, real in [('first', 'government_tax', 'IRS'), ('living', 'registration', 'VIN'),
                                     ('collaboration', 'medical_lab', 'labs'), ('care', 'vehicle', 'car')]:
            row = {'document_id': 1, 'doc_type': kind, 'similarity': .8, 'content': ''}
            self.assertAlmostEqual(self.engine._merge_and_rank([row], [], question)[0]['rerank_score'], .56)
            self.assertGreater(self.engine._merge_and_rank([row], [], real)[0]['rerank_score'], .56)

    def test_full_document_search_keeps_short_codes_and_late_matches(self):
        for question, wrong, right in [('W-2', 'Other income', 'W2'), ('VA', 'available', 'VA'),
                                       ('VIN', 'Living room', 'VIN'), ('K1', 'Overview', 'K-1'),
                                       ('Orchid', 'General', 'Orchid'), ('Müller', 'LLER', 'Müller'),
                                       ('青空商店', 'Other merchant', '青空商店'), ('София', 'Other city', 'София')]:
            chunks = [wrong] * 150 + [right]
            self.assertEqual(self.engine._rank_full_document_chunks(question, chunks)[0], (150, right), question)
        for form in ('W-2', 'K-1', 'K1s', '1099s'):
            self.assertTrue(self.engine._requires_latest_check(f'Where is my {form}?'), form)
            row = {'document_id': 1, 'doc_type': 'tax', 'similarity': .8, 'content': ''}
            self.assertGreater(self.engine._merge_and_rank([row], [], form)[0]['rerank_score'], .56, form)

    async def test_light_search_joins_all_four_overlapping_lookups_in_their_own_channels(self):
        ready = asyncio.Barrier(4)

        def search(value):
            async def run(*args, **kwargs):
                await ready.wait()
                return [value]
            return run

        with (patch.object(self.engine, '_cached_vector_search', search(1)),
              patch.object(query.embeddings_store, 'keyword_search', search(2)),
              patch.object(query.embeddings_store, 'entity_vector_search', search(3)),
              patch.object(query.embeddings_store, 'entity_keyword_search', search(4))):
            async with asyncio.timeout(1):
                result = await self.engine._retrieve_light('question')
        self.assertEqual([result[k] for k in ['vector_results', 'keyword_results', 'entity_results', 'entity_kw_results']],
                         [[1], [2], [3], [4]])

    async def test_subgraph_seeds_keep_first_match_order_then_document_neighbors(self):
        ids = [f'entity-{n:02d}' for n in range(20)]
        nodes = [{'properties': {'uuid': uid}} for uid in ids]
        hits = {'first': nodes[:7], 'next': nodes[5:12], 'last': nodes[10:]}
        doc_neighbors = {
            1: [n['properties'] for n in reversed(nodes[9:15])],
            2: [n['properties'] for n in reversed(nodes[14:])],
        }
        with (
            patch.object(self.engine, '_extract_entities_from_query', AsyncMock(return_value=['first', 'next'])),
            patch.object(self.engine, '_cached_vector_search', AsyncMock(return_value=[{'document_id': 1}, {'document_id': 2}])),
            patch.object(query.embeddings_store, 'keyword_search', AsyncMock(return_value=[])),
            patch.object(query.embeddings_store, 'entity_vector_search', AsyncMock(return_value=[])),
            patch.object(query.embeddings_store, 'entity_keyword_search', AsyncMock(return_value=[])),
            patch.object(query.graph_store, 'search_nodes', side_effect=lambda name, limit: hits[name]),
            patch.object(query.graph_store, 'get_document_entities', side_effect=lambda doc_id: doc_neighbors[doc_id]),
            patch.object(query.graph_store, 'get_subgraph', AsyncMock(return_value={})) as traverse,
            patch.object(query, 'cache_get', AsyncMock(return_value=None)),
            patch.object(query, 'cache_set', AsyncMock()),
        ):
            await self.engine._retrieve('Find matching entities')
            traverse.assert_awaited_once_with(ids[:15], depth=3)
            traverse.reset_mock()
            await self.engine._expand_graph(list(hits))
            traverse.assert_awaited_once_with(ids[:15], depth=3)

        # Document rank takes precedence over UUID sort, while neighbors within a doc break ties by UUID.
        doc1 = [{'uuid': f'z-{n:02d}'} for n in range(10)]
        doc2 = [{'uuid': f'a-{n:02d}'} for n in range(10)]
        expected = [f'z-{n:02d}' for n in range(10)] + [f'a-{n:02d}' for n in range(5)]
        for order1, order2 in ((doc1, doc2), (list(reversed(doc1)), list(reversed(doc2)))):
            by_doc = {10: order1, 20: order2}
            with (
                patch.object(self.engine, '_extract_entities_from_query', AsyncMock(return_value=[])),
                patch.object(self.engine, '_cached_vector_search', AsyncMock(return_value=[{'document_id': 10}, {'document_id': 20}])),
                patch.object(query.embeddings_store, 'keyword_search', AsyncMock(return_value=[])),
                patch.object(query.embeddings_store, 'entity_vector_search', AsyncMock(return_value=[])),
                patch.object(query.embeddings_store, 'entity_keyword_search', AsyncMock(return_value=[])),
                patch.object(query.graph_store, 'get_document_entities', side_effect=lambda doc_id: by_doc[doc_id]),
                patch.object(query.graph_store, 'get_subgraph', AsyncMock(return_value={})) as traverse,
                patch.object(query, 'cache_get', AsyncMock(return_value=None)),
                patch.object(query, 'cache_set', AsyncMock()),
            ):
                await self.engine._retrieve('Find matching entities')
                traverse.assert_awaited_once_with(expected, depth=3)

    def test_query_signals_match_whole_words_and_phrases(self):
        for text in ('value', 'available', 'returning', 'returned', 'policyholder'):
            self.assertFalse(self.engine._requires_latest_check(text), text)
        for text in ('(VA)', 'file a return.', 'POLICY:', 'Show my taxes', 'Find my prescriptions', 'My policies'):
            self.assertTrue(self.engine._requires_latest_check(text), text)
        for text in ('avoid', 'devoid', 'prior versions', 'replaced bystander'):
            self.assertFalse(self.engine._looks_superseded(text), text)
        for text in ('VOID.', 'was replaced by another copy', 'prior\nversion'):
            self.assertTrue(self.engine._looks_superseded(text), text)
        for text in ('call', 'small', 'hallway', 'recurringness'):
            self.assertFalse(self.engine._is_broad_query(f'{text} doors and windows'), text)
        self.assertTrue(self.engine._is_broad_query('ALL my receipts'))
        self.assertTrue(self.engine._is_broad_query('A complete list of doors and windows'))
        self.assertFalse(self.engine._is_broad_query('Does the total exceed 1,000?'))

    async def test_graph_routing_uses_complete_words_and_keeps_plurals_and_phrases(self):
        choose = self.engine._get_relevant_entity_types
        for question in ('Please show the first available update', 'Collaboration', 'care',
                         'flowers', 'the whole file', 'disclaimer', 'modeling'):
            self.assertEqual(await choose(question), [], question)
        for question, expected in (
            ('bank statements', {'FinancialItem', 'Contract'}),
            ('updated policies', {'InsurancePolicy'}),
            ('expenses for utilities', {'FinancialItem', 'Contract'}),
            ('bloodwork and diagnoses', {'MedicalResult', 'Condition'}),
            ('addresses for these companies', {'Location', 'Address', 'Organization'}),
            ('who signed the leases?', {'Person', 'Contract', 'DocumentRef'}),
            ('test\nresults from the VA', {'MedicalResult', 'Condition'}),
            ('vehicle serial numbers', {'Product', 'System'}),
            ('assigned service records', {'DateEvent', 'Event'}),
        ):
            self.assertEqual(set(await choose(question)), expected, question)

    async def test_graph_inventory_and_payment_followup(self):
        self.assertEqual(await self.engine._get_relevant_entity_types('hallway'), [])
        self.assertIn('MedicalResult', await self.engine._get_relevant_entity_types('all'))
        with (
            patch.object(self.engine, '_synthesize_with_gaps', AsyncMock(return_value={})),
            patch.object(self.engine, '_retrieve_light', AsyncMock(return_value={})) as retrieve,
        ):
            await self.engine._gap_review('All my billiard receipts', {}, [], 'deep', broad=True)
            retrieve.assert_not_awaited()
            await self.engine._gap_review('All my payments', {}, [], 'deep', broad=True)
        followup = retrieve.await_args.args[0]
        self.assertIn('current monthly payment', followup)
        self.assertNotRegex(followup, r'\b\d{4}\b')

    def test_only_typed_rate_limit_errors_trigger_fallback(self):
        request = httpx.Request('POST', 'https://example.test')
        for cls, code, message, expected in (
            (RateLimitError, 429, 'busy', True),
            (APIStatusError, 429, 'busy', True),
            (APIStatusError, 500, 'failed to generate response 429', False),
        ):
            error = cls(message, response=httpx.Response(code, request=request), body=None)
            self.assertEqual(query._is_rate_limited(error), expected, error)
        self.assertFalse(query._is_rate_limited(ValueError('unable to generate record 429')))

    def test_heuristic_planner_matches_complete_words_and_phrases(self):
        for question in ('Available?', 'A policyholder arrived', 'A small box', 'Look in the store',
                         'The inactive file', 'A note about indifference'):
            with self.subTest(question=question):
                plan = heuristic_plan(question, 'deep')
                self.assertEqual((plan['domain'], plan['intent']), ('general', 'lookup'))
                self.assertFalse(plan['requires_current'])
                self.assertEqual(plan['subqueries'], [{'role': 'primary', 'query': question}])
        for question, domain, intent in (
            ('(VA) benefits', 'military', 'lookup'),
            ('The most recent W-2?', 'tax', 'current_state'),
            ('Show my taxes', 'tax', 'lookup'),
            ('Find my prescriptions', 'medical', 'lookup'),
            ('See the records over time.', 'general', 'timeline'),
            ('North vs. south?', 'general', 'compare'),
            ('List folders.', 'general', 'broad_inventory'),
        ):
            with self.subTest(question=question):
                plan = heuristic_plan(question, 'deep')
                self.assertEqual((plan['domain'], plan['intent']), (domain, intent))
        for question in ('Show my taxes', 'Find my prescriptions'):
            with self.subTest(current_check=question):
                self.assertTrue(heuristic_plan(question, 'deep')['requires_current'])

    async def test_empty_planner_keeps_heuristic_queries_and_reports_fallback(self):
        question = 'What does the policy cover?'
        expected = heuristic_plan(question, 'strict')
        for pipeline in (False, True):
            self.engine.question_pipeline = pipeline
            with patch.object(query.strands_orchestrator, 'plan_query', AsyncMock(return_value={})):
                plan, trace = await self.engine._build_query_plan(question, 'strict')
            self.assertEqual(plan['planner'], 'heuristic')
            self.assertEqual(plan['subqueries'], expected['subqueries'])
            self.assertEqual(next(s['status'] for s in trace if s['step'] == 'planner'), 'fallback')
        self.engine.question_pipeline = False
        with patch.object(query.strands_orchestrator, 'plan_query', AsyncMock(return_value={'intent': 'compare'})):
            plan, trace = await self.engine._build_query_plan(question, 'strict')
        self.assertEqual(plan['planner'], 'strands')
        self.assertEqual(plan['intent'], 'compare')
        self.assertEqual(next(s['status'] for s in trace if s['step'] == 'planner'), 'ok')
