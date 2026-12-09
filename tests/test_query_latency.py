"""Request-owned concurrency keeps serial evidence order without live services."""
import asyncio
import copy
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from tests.runtime import configure_test_environment
configure_test_environment()
from app import query
from app.embeddings import EmbeddingsStore


class Gate:
    def __init__(self, values):
        self.values = values
        self.started = asyncio.Queue()
        self.release = {key: asyncio.Event() for key in values}
        self.active = 0
        self.peak = 0

    async def call(self, key, *args, **kwargs):
        self.active += 1
        self.peak = max(self.peak, self.active)
        await self.started.put(key)
        try:
            await self.release[key].wait()
            value = self.values[key]
            if isinstance(value, Exception):
                raise value
            return value
        finally:
            self.active -= 1


class QueryLatencyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.engine = object.__new__(query.QueryEngine)
        self.engine.question_pipeline = False

    async def run_gated(self, operation, gate, count):
        task = asyncio.create_task(operation)
        try:
            pending = count
            while pending:
                wave = [await asyncio.wait_for(gate.started.get(), .5) for _ in range(min(3, pending))]
                self.assertEqual(gate.active, min(3, pending))
                self.assertTrue(gate.started.empty())
                for key in reversed(wave):
                    gate.release[key].set()
                pending -= len(wave)
            result = await asyncio.wait_for(task, 1)
            self.assertEqual(gate.peak, min(3, count))
            self.assertEqual(gate.active, 0)
            return result
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_retrieve_overlaps_searches_and_keeps_rank_in_graph_results(self):
        initial = asyncio.Barrier(5)
        async def after_all_started(value):
            await initial.wait()
            return value
        hits = [{'document_id': n} for n in (1, 2, 1, 3, 4)]
        names = ['A', 'B', 'C', 'D']
        named = Gate({n: [{'properties': {'uuid': n, 'name': n}}] for n in names})
        neighbors = Gate({1: [{'uuid': 'A', 'name': 'duplicate'}, {'uuid': 'Y'}],
                          2: ValueError('unavailable document'), 3: [{'uuid': 'X'}], 4: []})
        async def reverse_waves(gate):
            for size in (3, 1):
                wave = [await gate.started.get() for _ in range(size)]
                self.assertEqual(gate.active, size)
                for key in reversed(wave):
                    gate.release[key].set()
        def search(value):
            async def run(*args, **kwargs):
                return await after_all_started(value)
            return run
        with (patch.object(self.engine, '_cached_vector_search', search(hits)),
              patch.object(query.embeddings_store, 'keyword_search', search(['keywords'])),
              patch.object(query.embeddings_store, 'entity_vector_search', search(['entities'])),
              patch.object(query.embeddings_store, 'entity_keyword_search', search(['entity keywords'])),
              patch.object(self.engine, '_extract_entities_from_query', search(names)),
              patch.object(query, 'cache_get', AsyncMock(return_value=None)),
              patch.object(query, 'cache_set', AsyncMock()),
              patch.object(query.graph_store, 'search_nodes', named.call),
              patch.object(query.graph_store, 'get_document_entities', neighbors.call),
              patch.object(query.graph_store, 'get_subgraph', AsyncMock(return_value={}))):
            async with asyncio.timeout(2):
                result, _, _ = await asyncio.gather(self.engine._retrieve('question'), reverse_waves(named),
                                                    reverse_waves(neighbors))
        self.assertEqual(result['vector_results'], hits)
        self.assertEqual(result['keyword_results'], ['keywords'])
        self.assertEqual(result['entity_results'], ['entities'])
        self.assertEqual(result['entity_kw_results'], ['entity keywords'])
        self.assertEqual(result['entity_names'], names)
        self.assertEqual([n['properties']['uuid'] for n in result['graph_nodes']], names + ['Y', 'X'])
        self.assertEqual(result['graph_nodes'][0]['properties']['name'], 'A')

    async def test_retrieval_failure_cancels_and_joins_the_other_searches(self):
        started = asyncio.Barrier(5)
        finished = []
        async def fail(*args, **kwargs):
            await started.wait()
            raise ValueError('failed lookup')
        async def wait(*args, **kwargs):
            try:
                await started.wait()
                await asyncio.Event().wait()
            finally:
                finished.append(True)
        with (patch.object(self.engine, '_cached_vector_search', fail),
              patch.object(query.embeddings_store, 'keyword_search', wait),
              patch.object(query.embeddings_store, 'entity_vector_search', wait),
              patch.object(query.embeddings_store, 'entity_keyword_search', wait),
              patch.object(self.engine, '_extract_entities_from_query', wait)):
            async with asyncio.timeout(2):
                with self.assertRaisesRegex(ValueError, 'failed lookup'):
                    await self.engine._retrieve('question')
        self.assertEqual(len(finished), 4)

    async def test_retrieval_cancellation_cancels_lookups_once_and_preserves_async_cleanup(self):
        started = asyncio.Barrier(5)
        all_started = asyncio.Event()
        cleanup_cancelled = []
        cleanup_finished = []
        cleaning = asyncio.Event()
        release_cleanup = asyncio.Event()
        async def wait_with_cleanup(*args, **kwargs):
            try:
                await started.wait()
                all_started.set()
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                try:
                    await release_cleanup.wait()
                    cleanup_finished.append(True)
                except asyncio.CancelledError:
                    cleanup_cancelled.append(True)
                    raise
        with (patch.object(self.engine, '_cached_vector_search', wait_with_cleanup),
              patch.object(query.embeddings_store, 'keyword_search', wait_with_cleanup),
              patch.object(query.embeddings_store, 'entity_vector_search', wait_with_cleanup),
              patch.object(query.embeddings_store, 'entity_keyword_search', wait_with_cleanup),
              patch.object(self.engine, '_extract_entities_from_query', wait_with_cleanup)):
            task = asyncio.create_task(self.engine._retrieve('question'))
            try:
                await asyncio.wait_for(all_started.wait(), 1)
                task.cancel()
                await asyncio.wait_for(cleaning.wait(), 1)
                task.cancel()
                await asyncio.sleep(0)
                release_cleanup.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 1)
            finally:
                release_cleanup.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(cleanup_cancelled, [])
        self.assertEqual(len(cleanup_finished), 5)

    async def test_delivery_checks_newly_opened_feedback_evicts_rejected_cache_hit_and_orders_cancel_eviction(self):
        import threading
        from app.cache import invalidate_on_sync
        from tests.test_query_delivery import RetrievedEngine
        from tests.test_answer_finalization import SupportedAuditor

        # 1. Feedback opened after pack tagging rejects delivery and does not leave a cache entry.
        invalidate_on_sync()
        engine = RetrievedEngine()
        flagged = set()
        trigger_once = [True]
        async def open_feedback(doc_ids):
            return set(flagged) & set(doc_ids)
        async def tag_pack(*args, **kwargs):
            pack = await RetrievedEngine._build_evidence_pack(engine, *args, **kwargs)
            for item in pack['items']:
                item['feedback_open'] = False
            if trigger_once[0]:
                trigger_once[0] = False
                flagged.add(101)
            return pack
        with (patch.object(engine, '_build_evidence_pack', side_effect=tag_pack),
              patch.object(query, 'strands_orchestrator', SupportedAuditor()),
              patch.object(query, 'source_dates', AsyncMock(return_value={})),
              patch.object(query.embeddings_store, 'get_incomplete_document_ids', AsyncMock(return_value=set())),
              patch.object(query.embeddings_store, 'get_open_feedback_document_ids', side_effect=open_feedback)):
            rejected = await engine.query('Recorded amount?')
            self.assertEqual(rejected['finalization']['disposition'], 'corpus_changed')
            self.assertEqual(rejected['sources'], [])
            flagged.clear()
            fresh = await engine.query('Recorded amount?')
            self.assertFalse(fresh['cached'])
            self.assertEqual(fresh['finalization']['disposition'], 'supported')

        # 2. A rejected cache hit is evicted so a later request recomputes fresh.
        invalidate_on_sync()
        engine = RetrievedEngine()
        incomplete = set()
        with (patch.object(query, 'strands_orchestrator', SupportedAuditor()),
              patch.object(query, 'source_dates', AsyncMock(return_value={})),
              patch.object(query.embeddings_store, 'get_open_feedback_document_ids', AsyncMock(return_value=set())),
              patch.object(query.embeddings_store, 'get_incomplete_document_ids', side_effect=lambda ids: set(incomplete))):
            first = await engine.query('Recorded amount?')
            self.assertFalse(first['cached'])
            incomplete.add(101)
            rejected_hit = await engine.query('Recorded amount?')
            self.assertTrue(rejected_hit['cached'])
            self.assertEqual(rejected_hit['finalization']['disposition'], 'corpus_changed')
            incomplete.clear()
            recomputed = await engine.query('Recorded amount?')
            self.assertFalse(recomputed['cached'])
            self.assertEqual(recomputed['finalization']['disposition'], 'supported')

        # 3. Cancelling during a threaded cache write still evicts after the write lands.
        invalidate_on_sync()
        engine = RetrievedEngine()
        in_write = threading.Event()
        release_write = threading.Event()
        original_set = query.query_cache.set
        def blocking_set(key, value, ttl=None):
            if value is not None:
                in_write.set()
                release_write.wait(2)
            return original_set(key, value, ttl=ttl)
        with (patch.object(query.query_cache, 'set', side_effect=blocking_set),
              patch.object(query, 'strands_orchestrator', SupportedAuditor()),
              patch.object(query, 'source_dates', AsyncMock(return_value={})),
              patch.object(query.embeddings_store, 'get_incomplete_document_ids', AsyncMock(return_value=set())),
              patch.object(query.embeddings_store, 'get_open_feedback_document_ids', AsyncMock(return_value=set()))):
            task = asyncio.create_task(engine.query('Recorded amount?'))
            try:
                await asyncio.to_thread(in_write.wait, 2)
                self.assertTrue(in_write.is_set())
                task.cancel()
                await asyncio.sleep(0.02)
                release_write.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2)
            finally:
                release_write.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            # The cancelled question returned without waiting; the write still lands first and the eviction follows it.
            await asyncio.wait_for(asyncio.gather(*query._cache_work), 2)
            after_cancel = await engine.query('Recorded amount?')
        self.assertFalse(after_cancel['cached'])

    def test_final_prompt_requires_original_passages_not_derived_summaries(self):
        prompt = self.engine._build_final_prompt('What amount?', 'strict', '', '', '', plan={'evaluated_at': '2026-09-04'})
        self.assertIn('original source passages in the canonical evidence pack', prompt)
        self.assertIn('derived summaries', prompt)

    async def test_verifier_reuses_boolean_feedback_flags_and_fills_incomplete_packs(self):
        from tests.test_answer_finalization import PACK, SupportedAuditor
        for flags, expected_calls in (([False, True], 0), ([False, None], 1), ([False, 'missing'], 1)):
            with self.subTest(flags=flags):
                items = [copy.deepcopy(PACK['items'][0]) for _ in flags]
                for index, (item, flag) in enumerate(zip(items, flags)):
                    item.update(id=f'chunk-{index}', document_id=101 + index)
                    if flag != 'missing':
                        item['feedback_open'] = flag
                pack = {'items': items}
                feedback = AsyncMock(return_value={102})
                with patch.object(query.embeddings_store, 'get_open_feedback_document_ids', feedback), \
                        patch.object(query, 'strands_orchestrator', SupportedAuditor()):
                    await self.engine._verify_repair_and_grade('Recorded amount?', 'The premium is $321.00 USD.',
                        {}, [], {'evaluated_at': '2026-09-04'}, 'strict', evidence_pack=pack)
                self.assertEqual(feedback.await_count, expected_calls)
                self.assertEqual([item['feedback_open'] for item in items], [False, True])

    async def test_snapshot_rejects_incomplete_source_during_cache_write_and_evicts_candidate(self):
        from app.cache import invalidate_on_sync
        from tests.test_query_delivery import RetrievedEngine
        from tests.test_answer_finalization import SupportedAuditor
        invalidate_on_sync()
        engine = RetrievedEngine()
        incomplete = set()
        async def check(doc_ids):
            self.assertEqual(doc_ids, [101])
            return set(incomplete)
        write = query.cache_set
        async def mark_incomplete(cache, key, value, **kwargs):
            await write(cache, key, value, **kwargs)
            if value is not None:
                incomplete.add(101)
        with (patch.object(query, 'strands_orchestrator', SupportedAuditor()),
              patch.object(query, 'source_dates', AsyncMock(return_value={})),
              patch.object(query.embeddings_store, 'get_open_feedback_document_ids', AsyncMock(return_value=set())),
              patch.object(query.embeddings_store, 'get_incomplete_document_ids', side_effect=check) as checks):
            with patch.object(query, 'cache_set', mark_incomplete):
                rejected = await engine.query('Recorded amount?')
            self.assertEqual(rejected['finalization']['disposition'], 'corpus_changed')
            self.assertFalse(rejected['claim_ledger']['claims'])
            incomplete.clear()
            fresh = await engine.query('Recorded amount?')
            cached = await engine.query('Recorded amount?')
        self.assertFalse(fresh['cached'])
        self.assertTrue(cached['cached'])
        self.assertEqual(checks.await_count, 3)

    async def test_cache_reader_checks_snapshot_while_writer_is_checking_the_same_candidate(self):
        from app.cache import invalidate_on_sync
        from tests.test_query_delivery import RetrievedEngine
        from tests.test_answer_finalization import SupportedAuditor
        invalidate_on_sync()
        engine = RetrievedEngine()
        checking, release = asyncio.Event(), asyncio.Event()
        async def incomplete(doc_ids):
            if not checking.is_set():
                checking.set()
                await release.wait()
            return {101}
        with (patch.object(query, 'strands_orchestrator', SupportedAuditor()),
              patch.object(query, 'source_dates', AsyncMock(return_value={})),
              patch.object(query.embeddings_store, 'get_open_feedback_document_ids', AsyncMock(return_value=set())),
              patch.object(query.embeddings_store, 'get_incomplete_document_ids', side_effect=incomplete)):
            writer = asyncio.create_task(engine.query('Recorded amount?'))
            try:
                async with asyncio.timeout(2):
                    await checking.wait()
                    reader = await engine.query('Recorded amount?')
            finally:
                release.set()
                fresh = await writer
        self.assertTrue(reader['cached'])
        for result in (fresh, reader):
            self.assertEqual(result['finalization']['disposition'], 'corpus_changed')
            self.assertEqual(result['sources'], [])
            self.assertEqual(result['claim_ledger']['claims'], [])

    async def test_gap_searches_overlap_and_merge_in_proposal_order(self):
        from app.source_discovery import SourceDiscovery
        for broad, pipeline in ((False, False), (True, False), (False, True)):
            with self.subTest(broad=broad, question_pipeline=pipeline):
                self.engine.question_pipeline = pipeline
                proposals = [f'search {i}' for i in range(5)]
                used = proposals[:5 if broad or pipeline else 3]
                gate = Gate({q: {'vector_results': [{'document_id': i, 'content': q}]} for i, q in enumerate(used)})
                target, method = ((SourceDiscovery, 'search') if pipeline else
                                  (self.engine, '_retrieve_light' if broad else '_retrieve'))
                with patch.object(self.engine, '_synthesize_with_gaps', AsyncMock(return_value={'confidence': 1.0, 'follow_up_queries': proposals})), \
                        patch.object(target, method, side_effect=gate.call):
                    _, context, searches, _ = await self.run_gated(
                        self.engine._gap_review('Recorded items?', {}, [], 'deep', broad=broad), gate, len(used))
                self.assertEqual(searches, used)
                self.assertEqual([r['content'] for r in context['vector_results']], used)

    async def test_graph_lookups_overlap_keep_first_duplicate_and_skip_failures(self):
        names = [f'Entity {i}' for i in range(14)]
        values = {name: [{'properties': {'uuid': str(i % 4), 'name': name}}] for i, name in enumerate(names[:12])}
        values[names[2]] = ValueError('synthetic failure')
        gate = Gate(values)
        with patch.object(query.graph_store, 'search_nodes', side_effect=gate.call), \
                patch.object(query.graph_store, 'get_subgraph', AsyncMock(return_value={})):
            context = await self.run_gated(self.engine._expand_graph(names), gate, 12)
        self.assertEqual([n['properties']['name'] for n in context['graph_nodes']], [names[i] for i in (0, 1, 3, 6)])

    async def test_document_fetches_overlap_keep_slice_deduplication_and_failures(self):
        values = {i: {'content': f'Recorded value {i}', 'title': f'Record {i}'} for i in range(1, 5)}
        values[2] = ValueError('synthetic failure')
        gate = Gate(values)
        with patch.object(query.paperless_client, 'get_document', side_effect=gate.call):
            chunks = await self.run_gated(self.engine._expand_source_documents(
                'Recorded value?', [1, 2, 1, 3, 4, 5], high_accuracy=True), gate, 4)
        self.assertEqual([r['document_id'] for r in chunks], [1, 3, 4])

    async def test_cancelled_operations_join_children_even_after_repeated_cancellation(self):
        from app.source_discovery import SourceDiscovery
        for kind in ('gap', 'broad_gap', 'pipeline_gap', 'graph', 'documents'):
            with self.subTest(kind=kind):
                self.engine.question_pipeline = kind == 'pipeline_gap'
                active = set()
                started = asyncio.Event()
                cleaning = asyncio.Event()
                finish_cleanup = asyncio.Event()
                async def blocked(key, *args, **kwargs):
                    active.add(key)
                    if len(active) == 3:
                        started.set()
                    try:
                        await asyncio.Event().wait()
                    finally:
                        cleaning.set()
                        await finish_cleanup.wait()
                        active.remove(key)
                if kind in ('gap', 'broad_gap', 'pipeline_gap'):
                    target, method = ((SourceDiscovery, 'search') if kind == 'pipeline_gap' else
                                      (self.engine, '_retrieve_light' if kind == 'broad_gap' else '_retrieve'))
                    operation = self.engine._gap_review('Recorded items?', {}, [], 'deep', broad=kind == 'broad_gap')
                elif kind == 'graph':
                    target, method = query.graph_store, 'search_nodes'
                    operation = self.engine._expand_graph(list('abcdef'))
                else:
                    target, method = query.paperless_client, 'get_document'
                    operation = self.engine._expand_source_documents('Recorded?', list(range(5)), True)
                with patch.object(self.engine, '_synthesize_with_gaps', AsyncMock(return_value={'follow_up_queries': list('abc')})), \
                        patch.object(target, method, side_effect=blocked):
                    task = asyncio.create_task(operation)
                    try:
                        await asyncio.wait_for(started.wait(), .5)
                        task.cancel()
                        await asyncio.wait_for(cleaning.wait(), .5)
                        task.cancel()
                        self.assertTrue(active)
                        finish_cleanup.set()
                        with self.assertRaises(asyncio.CancelledError):
                            await asyncio.wait_for(task, 1)
                        self.assertFalse(active)
                    finally:
                        finish_cleanup.set()
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

    async def test_embedding_reuse_is_per_query_and_per_request(self):
        store = object.__new__(EmbeddingsStore)
        store.generate_embedding = AsyncMock(return_value=[.5])
        connection = SimpleNamespace(fetch=AsyncMock(return_value=[]))
        manager = type('Connection', (), {'__aenter__': AsyncMock(return_value=connection), '__aexit__': AsyncMock()})()
        store.pool = SimpleNamespace(acquire=lambda: manager)
        from app.embeddings import query_embedding_scope
        for _ in range(2):
            async with query_embedding_scope():
                await asyncio.gather(store.vector_search('same'), store.entity_vector_search('same'),
                                     store.vector_search_by_doc_ids('same', [1]), store.vector_search('different'))
        self.assertEqual(store.generate_embedding.await_count, 4)

    async def test_embedding_scope_joins_cancelled_provider_and_isolates_simultaneous_requests(self):
        from app.embeddings import query_embedding_scope
        store = object.__new__(EmbeddingsStore)
        gate = Gate({'same': [.5]})
        store.generate_embedding = AsyncMock(side_effect=gate.call)
        async def request():
            async with query_embedding_scope():
                return await store._query_embedding('same')
        tasks = [asyncio.create_task(request()) for _ in range(2)]
        try:
            await asyncio.wait_for(gate.started.get(), .5)
            await asyncio.wait_for(gate.started.get(), .5)
            tasks[0].cancel()
            with self.assertRaises(asyncio.CancelledError):
                await tasks[0]
            self.assertEqual(gate.active, 1)
            gate.release['same'].set()
            self.assertEqual(await tasks[1], [.5])
            self.assertEqual(store.generate_embedding.await_count, 2)
            self.assertEqual(gate.active, 0)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def test_audit_and_repair_timing_preserves_inputs_and_failures(self):
        calls = SimpleNamespace(audit_answer_units=AsyncMock(return_value={'ok': True}),
                                repair_answer=AsyncMock(side_effect=ValueError('synthetic failure')))
        timing = {'audit': [], 'repair': []}
        token = query._REQUEST_TIMINGS.set(timing)
        try:
            observed = query._TimedFinalization(calls)
            args = ('question', ['units'], ['spans'], {'plan': True})
            self.assertEqual(await observed.audit_answer_units(*args), {'ok': True})
            with self.assertRaisesRegex(ValueError, 'synthetic failure'):
                await observed.repair_answer(*args)
            calls.audit_answer_units.assert_awaited_once_with(*args)
            calls.repair_answer.assert_awaited_once_with(*args)
            self.assertEqual(len(timing['audit']), 1)
            self.assertEqual(len(timing['repair']), 1)
        finally:
            query._REQUEST_TIMINGS.reset(token)

    async def test_one_content_free_stage_line_per_request_includes_each_audit_and_repair(self):
        from tests.test_query_delivery import RetrievedEngine
        from tests.test_answer_finalization import SupportedAuditor
        engine = RetrievedEngine()
        with patch.object(query, 'strands_orchestrator', SupportedAuditor()), \
                patch.object(query, 'cache_get', AsyncMock(return_value=None)), \
                patch.object(query, 'cache_set', AsyncMock()), \
                patch.object(query.embeddings_store, 'get_incomplete_document_ids', AsyncMock(return_value=set())), \
                patch.object(query.embeddings_store, 'get_open_feedback_document_ids', AsyncMock(return_value=set())), \
                patch.object(query, 'source_dates', AsyncMock(return_value={})), \
                self.assertLogs('app.query', level='INFO') as logs:
            await engine.query('Recorded premium?', mode='deep')
        lines = [line.split('query_stage_timings ', 1)[1] for line in logs.output if 'query_stage_timings ' in line]
        self.assertEqual(len(lines), 1)
        timing = json.loads(lines[0])
        self.assertEqual(set(('planning', 'primary_retrieval', 'gap_review', 'expansion', 'draft', 'audit', 'repair')) - timing['seconds'].keys(), set())
        self.assertTrue(timing['seconds']['audit'])
        self.assertNotIn('premium', lines[0])
