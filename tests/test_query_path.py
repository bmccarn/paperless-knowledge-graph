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

    async def test_graph_inventory_and_payment_followup(self):
        self.assertEqual(await self.engine._get_relevant_entity_types('hallway'), [])
        self.assertIn('MedicalResult', await self.engine._get_relevant_entity_types('all'))
        with (
            patch.object(self.engine, '_synthesize_with_gaps', AsyncMock(return_value={})),
            patch.object(self.engine, '_retrieve_light', AsyncMock(return_value={})) as retrieve,
        ):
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
