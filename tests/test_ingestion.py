"""Ingestion behavior through real modules and controlled dependency adapters."""
import asyncio
import copy
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from tests.runtime import configure_test_environment

configure_test_environment()

from app import pipeline
from app.paperless import PaperlessClient
from tests.test_extraction_recovery import SDKWire, SOURCE, STAGES


class PaperlessFixture:
    def __init__(self, documents):
        self.documents = {doc['id']: copy.deepcopy(doc) for doc in documents}
        self.fetches = []

    async def get_all_documents(self, modified_after=None, page_size=100, cancel_event=None):
        self.fetches.append(modified_after)
        return [copy.deepcopy(doc) for doc in self.documents.values()
                if modified_after is None or datetime.fromisoformat(doc['modified']) > modified_after]

    async def get_document(self, doc_id):
        if doc_id not in self.documents:
            response = httpx.Response(404, request=httpx.Request('GET', 'http://paperless.test/api/documents/'))
            response.raise_for_status()
        return copy.deepcopy(self.documents[doc_id])

    async def get_skip_tag_ids(self, *, refresh=False, cancel_event=None):
        return {99}

    has_any_tag = staticmethod(PaperlessClient.has_any_tag)
    partition_indexable_documents = PaperlessClient.partition_indexable_documents
    should_purge_document = PaperlessClient.should_purge_document


class GraphFixture:
    def __init__(self):
        self.documents = {}
        self.fail_delete = False
        self.fail_create = False
        self.deleted = []
        self.relationships = []

    async def get_all_document_ids(self):
        return set(self.documents)

    async def delete_document_graph(self, doc_id):
        self.deleted.append(doc_id)
        if self.fail_delete:
            raise RuntimeError('graph delete failed')
        self.documents.pop(doc_id, None)

    async def create_document_node(self, **document):
        if self.fail_create:
            raise RuntimeError('graph create failed')
        self.documents[document['paperless_id']] = copy.deepcopy(document)
        return str(document['paperless_id'])

    async def create_relationship(self, *args):
        self.relationships.append(args)

    async def search_nodes(self, *args, **kwargs):
        return []


class EmbeddingsFixture:
    def __init__(self):
        self.hashes = {}
        self.fingerprints = {}
        self.failures = {}
        self.chunks = {}
        self.last_sync = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.fail_generate = False
        self.fail_store = False
        self.generated = []
        self.writes = []
        self.during_store = None

    async def get_last_sync(self):
        return self.last_sync

    async def set_last_sync(self, value):
        self.last_sync = value

    async def get_document_embedding_ids(self):
        return {doc_id for doc_id, _ in self.chunks}

    async def get_document_hash_ids(self):
        return set(self.hashes)

    async def get_doc_hash(self, doc_id):
        return self.hashes.get(doc_id)

    async def delete_doc_hash(self, doc_id):
        self.hashes.pop(doc_id, None)
        self.fingerprints.pop(doc_id, None)
        self.writes.append(('delete_hash', doc_id))

    async def get_ingestion_fingerprints(self, doc_ids=None):
        return {doc_id: self.fingerprints.get(doc_id) for doc_id in self.hashes
                if doc_ids is None or doc_id in doc_ids}

    async def set_doc_hash(self, doc_id, value, *, ingestion_fingerprint=None):
        self.hashes[doc_id] = value
        self.fingerprints[doc_id] = ingestion_fingerprint
        self.writes.append(('commit_hash', doc_id))

    async def get_extraction_failures(self):
        return copy.deepcopy(self.failures)

    async def record_extraction_failure(self, doc_id, fingerprint, failed_at):
        same = self.failures.get(doc_id, {}).get('fingerprint') == fingerprint
        attempts = self.failures[doc_id]['attempts'] + 1 if same else 1
        self.failures[doc_id] = {'fingerprint': fingerprint, 'attempts': attempts, 'last_failed_at': failed_at}

    async def delete_extraction_failure(self, doc_id):
        self.failures.pop(doc_id, None)

    async def delete_document_embeddings(self, doc_id):
        self.chunks = {key: value for key, value in self.chunks.items() if key[0] != doc_id}

    async def generate_embedding(self, text):
        self.generated.append(text)
        return [] if self.fail_generate else [0.1, 0.2, 0.3]

    async def generate_embeddings(self, texts):
        self.generated.extend(texts)
        if self.fail_generate:
            raise RuntimeError('embedding request failed')
        return [[0.1, 0.2, 0.3] for _ in texts]

    async def store_document_embedding(self, doc_id, content, chunk_index=0, **kwargs):
        if self.during_store:
            self.during_store()
        if self.fail_store:
            raise RuntimeError('chunk write failed')
        assert kwargs.get('embedding'), 'vectors must be prepared before replacement'
        self.chunks[doc_id, chunk_index] = content
        self.writes.append(('chunk', doc_id))


class ClassifierFixture:
    fail = False

    async def classify(self, title, content):
        if self.fail:
            raise RuntimeError('classification failed')
        return {'doc_type': 'generic', 'confidence': 0.9}


class ExtractionFixture:
    def __init__(self):
        self.fail = False
        self.coverage = 'complete'
        self.started = None
        self.release = None
        self.seen = []

    async def extract(self, title, content, doc_type):
        self.seen.append(content)
        if self.started is not None:
            self.started.set()
            await self.release.wait()
        if self.fail:
            raise RuntimeError('extraction failed')
        return {'confidence': 0.9, 'all_entities': [], 'people': [], 'organizations': [],
                'extraction_coverage': {'status': self.coverage, 'total_characters': len(content),
                                        'covered_characters': len(content)},
                'metadata_evidence': {}, 'metadata_conflicts': [], 'extraction_issues': []}


class ResolverFixture:
    def __init__(self):
        self.hydrated = 0

    async def hydrate_review_identities(self):
        self.hydrated += 1

    async def resolve_all_entities(self):
        return {'total_merged': 0}


class SummaryModelFixture:
    def __init__(self, **kwargs):
        self.chat = SimpleNamespace(completions=self)

    async def create(self, **kwargs):
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content='Synthetic summary. ' * 20))])

    async def close(self):
        pass


def document(doc_id=1, content='Source statement amount $25.', modified='2026-02-01T00:00:00+00:00'):
    return {'id': doc_id, 'title': f'Document {doc_id}', 'content': content,
            'modified': modified, 'created': '2026-01-01', 'tags': []}


class IngestionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.paperless = PaperlessFixture([document()])
        self.graph = GraphFixture()
        self.embeddings = EmbeddingsFixture()
        self.classifier = ClassifierFixture()
        self.extractor = ExtractionFixture()
        self.resolver = ResolverFixture()
        self.invalidations = []
        self.cached_answers = {}

        def invalidate():
            self.invalidations.append(True)
            self.cached_answers.clear()

        self.patches = [
            patch.object(pipeline, 'paperless_client', self.paperless),
            patch.object(pipeline, 'graph_store', self.graph),
            patch.object(pipeline, 'embeddings_store', self.embeddings),
            patch.object(pipeline, 'classifier', self.classifier),
            patch.object(pipeline, 'extractor', self.extractor),
            patch.object(pipeline, 'entity_resolver', self.resolver),
            patch.object(pipeline, 'invalidate_on_sync', invalidate),
            patch.object(pipeline.settings, 'max_concurrent_docs', 1),
            patch('openai.AsyncOpenAI', SummaryModelFixture),
        ]
        for item in self.patches:
            item.start()
        self.addCleanup(lambda: [item.stop() for item in reversed(self.patches)])

    def existing(self, doc_id=1):
        self.graph.documents[doc_id] = {'paperless_id': doc_id, 'title': 'Existing usable document'}
        self.embeddings.chunks[doc_id, 0] = 'Existing usable chunk'
        self.embeddings.hashes[doc_id] = PaperlessClient.content_hash(self.paperless.documents[doc_id]['content'])

    async def test_failed_document_retries_without_paperless_change(self):
        previous = self.embeddings.last_sync
        self.extractor.fail = True
        result = await pipeline.sync_documents()
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(self.embeddings.last_sync, previous)
        self.extractor.fail = False
        result = await pipeline.sync_documents()
        self.assertEqual(result['processed'], 1)
        self.assertTrue(result['checkpoint_advanced'])
        self.assertEqual(self.embeddings.last_sync.isoformat(), result['scan_started_at'])
        self.assertIn(1, self.embeddings.hashes)

    def clock(self):
        """Control the pipeline clock; advance it with `now[0] += timedelta(...)`."""
        now = [datetime(2026, 6, 1, tzinfo=timezone.utc)]
        patcher = patch.object(pipeline, '_now', lambda: now[0])
        patcher.start()
        self.addCleanup(patcher.stop)
        return now

    async def fail_three_times(self, now):
        self.extractor.fail = True
        for _ in range(3):
            self.assertEqual((await pipeline.sync_documents())['status'], 'failed')
            now[0] += timedelta(minutes=5)
        self.assertEqual(len(self.extractor.seen), 3)

    async def test_third_failure_defers_retries_for_a_day_then_retries_once(self):
        now = self.clock()
        await self.fail_three_times(now)
        previous = self.embeddings.last_sync
        failed_at = self.embeddings.failures[1]['last_failed_at']
        now[0] = failed_at + timedelta(hours=24) - timedelta(seconds=1)
        result = await pipeline.sync_documents()
        self.assertEqual(len(self.extractor.seen), 3)
        self.assertEqual((result['status'], result['errors'], result['deferred_failures']), ('completed', 0, [1]))
        self.assertTrue(result['checkpoint_advanced'])
        self.assertGreater(self.embeddings.last_sync, previous)
        self.assertNotIn(1, self.embeddings.hashes)
        now[0] = failed_at + timedelta(hours=24)
        self.assertEqual((await pipeline.sync_documents())['status'], 'failed')
        self.assertEqual(len(self.extractor.seen), 4)
        self.assertEqual(self.embeddings.failures[1]['attempts'], 4)
        self.assertEqual((await pipeline.sync_documents())['deferred_failures'], [1])
        self.assertEqual(len(self.extractor.seen), 4)

    async def test_a_retried_listing_still_defers_the_failing_document_and_advances_the_checkpoint(self):
        now = self.clock()
        await self.fail_three_times(now)
        previous = self.embeddings.last_sync
        calls = []

        def listing(request):
            calls.append(request)
            if len(calls) == 1:
                return httpx.Response(503)
            return httpx.Response(200, json={'results': list(self.paperless.documents.values()), 'next': None})

        real = PaperlessClient()
        real.RETRY_BACKOFF_SECONDS = 0
        real._client = httpx.AsyncClient(transport=httpx.MockTransport(listing))
        self.paperless.get_all_documents = real.get_all_documents
        result = await pipeline.sync_documents()
        self.assertEqual(len(calls), 2)  # the 503 and its retry: one listing
        self.assertEqual(len(self.extractor.seen), 3)
        self.assertEqual((result['status'], result['errors'], result['deferred_failures']), ('completed', 0, [1]))
        self.assertTrue(result['checkpoint_advanced'])
        self.assertGreater(self.embeddings.last_sync, previous)

    def serve_listing(self, handler=None):
        """Serve self.paperless.documents through the real client; return the recorded listing requests."""
        listings = []

        def listing(request):
            if handler and (reply := handler(request)):
                return reply
            listings.append(dict(request.url.params))
            return httpx.Response(200, json={'results': list(self.paperless.documents.values()), 'next': None})

        real = PaperlessClient()
        real.RETRY_BACKOFF_SECONDS = 0
        real._client = httpx.AsyncClient(transport=httpx.MockTransport(listing))
        self.paperless.get_all_documents = real.get_all_documents
        return listings

    async def test_a_sync_and_a_freshness_scan_list_the_archive_in_the_same_large_pages(self):
        from app import main
        self.paperless.documents = {i: document(i) for i in range(1, 1001)}
        for doc_id, doc in self.paperless.documents.items():
            self.existing(doc_id)
            self.embeddings.fingerprints[doc_id] = PaperlessClient.ingestion_fingerprint(doc)
        self.embeddings.last_sync = datetime(2026, 12, 1, tzinfo=timezone.utc)
        self.graph.get_counts = AsyncMock(return_value={'documents': 1000})
        docs = list(self.paperless.documents.values())
        for cap, requests in ((100000, 4), (100, 10)):  # Paperless-ngx's own limit, then a server that allows less
            asked = []

            def listing(request):
                size, page = (int(request.url.params[key]) for key in ('page_size', 'page'))
                asked.append(size)
                size = min(size, cap)
                return httpx.Response(200, json={'results': docs[(page - 1) * size:page * size],
                                                 'next': 'more' if page * size < len(docs) else None})

            real = PaperlessClient()
            real._client = httpx.AsyncClient(transport=httpx.MockTransport(listing))
            self.paperless.get_all_documents = real.get_all_documents
            with self.subTest(cap=cap), patch.object(main, 'paperless_client', self.paperless), \
                 patch.object(main, 'graph_store', self.graph), \
                 patch.object(main, 'embeddings_store', self.embeddings), \
                 patch.object(main, '_freshness_cache', None), patch.object(main, '_freshness_cache_at', 0):
                self.assertEqual([doc['id'] for doc in await real.get_all_documents()], list(range(1, 1001)))
                self.assertEqual(asked, [250] * requests)
                asked.clear()
                result = await pipeline.sync_documents()
                self.assertEqual((result['total'], result['deleted'], result['errors']), (0, 0, 0))
                self.assertEqual(asked, [250] * requests)
                asked.clear()
                snapshot = await main._freshness_snapshot(force=True)
                self.assertEqual((snapshot['paperless_documents'], snapshot['stale']), (1000, False))
                self.assertEqual(asked, [250] * requests)

    async def test_one_full_listing_selects_the_changed_documents(self):
        self.embeddings.last_sync = datetime(2026, 8, 1, tzinfo=timezone.utc)
        old, new = '2026-02-01T00:00:00+00:00', '2026-09-01T00:00:00+00:00'
        self.paperless.documents = {
            1: document(1, modified=old),                       # unchanged
            2: document(2, content='New text $9.', modified=new),  # modified
            3: document(3, modified=old),                       # unchanged, but a skip tag holds it now
            4: document(4, modified=new),                       # modified, index record already current
        }
        self.paperless.documents[3]['tags'] = [99]
        for doc_id in (1, 3, 4):
            self.existing(doc_id)
            self.embeddings.fingerprints[doc_id] = PaperlessClient.ingestion_fingerprint(self.paperless.documents[doc_id])
        self.existing(2)
        self.embeddings.fingerprints[2] = 'stale'
        self.graph.documents[5] = {'paperless_id': 5, 'title': 'Deleted in Paperless'}  # deleted
        self.embeddings.hashes[5] = 'old'
        listings = self.serve_listing()
        result = await pipeline.sync_documents()
        self.assertEqual(listings, [{'ordering': '-modified', 'page': '1', 'page_size': '250'}])
        by_doc = {r['doc_id']: r['status'] for r in result['results']}
        self.assertEqual(by_doc, {2: 'processed', 4: 'skipped', 3: 'processed', 5: 'processed'})
        self.assertEqual((result['total'], result['held'], result['deleted']), (4, 1, 2))
        self.assertEqual(set(self.graph.documents), {1, 2, 4})
        self.assertNotIn(1, [r['doc_id'] for r in result['results']])
        self.assertTrue(result['checkpoint_advanced'])

    def test_modified_time_comparison_across_formats_and_gaps(self):
        checkpoint = datetime(2026, 8, 1, tzinfo=timezone.utc)
        for modified, expected in [('2026-08-01T00:00:00Z', False), ('2026-08-01T00:00:01Z', True),
                                   ('2026-08-01T02:00:00+02:00', False), ('2026-08-01T01:59:59-02:00', True),
                                   ('not a time', True), (None, True)]:
            self.assertIs(pipeline._modified_after({'modified': modified}, checkpoint), expected, modified)
        self.assertTrue(pipeline._modified_after({}, checkpoint))
        self.assertTrue(pipeline._modified_after({'modified': '2020-01-01T00:00:00Z'}, None))

    async def test_a_failed_listing_page_keeps_the_checkpoint(self):
        previous = self.embeddings.last_sync
        self.paperless.documents[2] = document(2)

        def pages(request):
            if request.url.params['page'] == '1':
                return httpx.Response(200, json={'results': [self.paperless.documents[2]], 'next': 'page2'})
            return httpx.Response(500)

        self.serve_listing(pages)
        with self.assertRaises(httpx.HTTPStatusError):
            await pipeline.sync_documents()
        self.assertEqual(self.embeddings.last_sync, previous)
        self.assertEqual(self.graph.documents, {})

    async def test_an_edit_during_the_listing_is_selected_by_the_next_sync(self):
        await pipeline.sync_documents()
        started = []

        def edit_after_listing(request):
            if not started:
                started.append(1)
                body = {'results': [copy.deepcopy(self.paperless.documents[1])], 'next': None}
                # Only the modified time changes, so the fingerprint cannot select the document.
                self.paperless.documents[1]['modified'] = datetime.now(timezone.utc).isoformat()
                return httpx.Response(200, json=body)

        self.serve_listing(edit_after_listing)
        edited = await pipeline.sync_documents()
        self.assertEqual(edited['total'], 0)
        self.assertEqual(self.embeddings.last_sync.isoformat(), edited['scan_started_at'])
        self.assertEqual((await pipeline.sync_documents())['total'], 1)
        self.assertEqual((await pipeline.sync_documents())['total'], 0)

    async def test_a_cancelled_listing_defers_nothing_and_keeps_the_failure_records(self):
        now = self.clock()
        await self.fail_three_times(now)
        previous, failures = self.embeddings.last_sync, copy.deepcopy(self.embeddings.failures)
        cancel = asyncio.Event()
        cancel.set()

        def unavailable(request):
            return httpx.Response(503)

        real = PaperlessClient()
        real._client = httpx.AsyncClient(transport=httpx.MockTransport(unavailable))
        self.paperless.get_all_documents = real.get_all_documents
        result = await pipeline.sync_documents(cancel_event=cancel)
        self.assertEqual((result['status'], result['total'], result['errors'], result['deferred_failures']),
                         ('cancelled', 0, 0, []))
        self.assertFalse(result['checkpoint_advanced'])
        self.assertEqual(self.embeddings.last_sync, previous)
        self.assertEqual(self.embeddings.failures, failures)

    async def test_changed_fingerprint_and_explicit_reindex_bypass_the_delay(self):
        now = self.clock()
        await self.fail_three_times(now)
        self.paperless.documents[1]['title'] = 'Corrected title'
        self.assertEqual((await pipeline.sync_documents())['status'], 'failed')
        self.assertEqual(len(self.extractor.seen), 4)
        self.assertEqual(self.embeddings.failures[1]['attempts'], 1)
        await pipeline.sync_documents()
        await pipeline.sync_documents()
        self.assertEqual(self.embeddings.failures[1]['attempts'], 3)
        self.assertEqual((await pipeline.sync_documents())['deferred_failures'], [1])
        self.assertEqual(len(self.extractor.seen), 6)
        self.assertEqual((await pipeline.reindex_document(1))['status'], 'error')
        self.assertEqual(len(self.extractor.seen), 7)
        self.extractor.fail = False
        self.assertEqual((await pipeline.reindex_document(1))['status'], 'processed')
        self.assertEqual(self.embeddings.failures, {})
        self.assertIn(1, self.embeddings.hashes)

    async def test_success_after_the_delay_clears_the_failure_state(self):
        now = self.clock()
        await self.fail_three_times(now)
        self.extractor.fail = False
        now[0] += timedelta(hours=25)
        result = await pipeline.sync_documents()
        self.assertEqual(result['processed'], 1)
        self.assertEqual(self.embeddings.failures, {})

    async def test_a_new_failure_beside_a_deferred_one_still_holds_the_checkpoint(self):
        now = self.clock()
        await self.fail_three_times(now)
        self.paperless.documents[2] = document(2)
        previous = self.embeddings.last_sync
        result = await pipeline.sync_documents()
        self.assertEqual((result['status'], result['errors'], result['deferred_failures']), ('failed', 1, [1]))
        self.assertFalse(result['checkpoint_advanced'])
        self.assertEqual(self.embeddings.last_sync, previous)

    async def test_failed_listing_keeps_failed_sync_behavior(self):
        now = self.clock()
        await self.fail_three_times(now)
        previous = self.embeddings.last_sync
        self.paperless.get_all_documents = AsyncMock(side_effect=RuntimeError('listing failed'))
        with self.assertRaises(RuntimeError):
            await pipeline.sync_documents()
        self.assertEqual(self.embeddings.last_sync, previous)

    async def test_successful_extraction_clears_failures_even_when_a_later_write_fails(self):
        now = self.clock()
        await self.fail_three_times(now)
        self.extractor.fail = False
        self.embeddings.fail_generate = True
        self.assertEqual((await pipeline.reindex_document(1))['status'], 'error')
        self.assertEqual(self.embeddings.failures, {})
        self.embeddings.fail_generate = False
        self.assertEqual((await pipeline.sync_documents())['processed'], 1)

    async def test_only_classification_and_extraction_failures_count(self):
        self.embeddings.fail_generate = True
        self.assertEqual((await pipeline.sync_documents())['status'], 'failed')
        self.assertEqual(self.embeddings.failures, {})
        self.embeddings.fail_generate = False
        self.classifier.fail = True
        try:
            await pipeline.sync_documents()
        finally:
            self.classifier.fail = False
        self.assertEqual(self.embeddings.failures[1]['attempts'], 1)

    async def test_deferred_document_stays_failed_in_freshness_and_steward_runs_after_sync(self):
        from app import main
        now = self.clock()
        await self.fail_three_times(now)
        self.serve_status(main)
        main._last_failed_extraction = None  # as after a restart: only the persisted rows remain
        snapshot = await main._freshness_snapshot(force=True)
        self.assertEqual([ref['id'] for ref in snapshot['drift']['missing_hashes']], [1])
        self.assertEqual([ref['id'] for ref in snapshot['drift']['deferred_failures']], [1])
        self.assertEqual(snapshot['deferred_failure_documents'], 1)
        now[0] += timedelta(hours=25)
        self.assertEqual((await main._freshness_snapshot(force=True))['deferred_failure_documents'], 0)
        now[0] -= timedelta(hours=25)
        main._tasks.clear()
        main._cancel_events.clear()
        steward = AsyncMock(return_value='steward-task')
        with patch.object(main, 'invalidate_on_sync', lambda: None), patch.object(main, '_run_entity_steward_task', steward):
            task_id = await main._run_sync_task()
            await asyncio.wait_for(asyncio.gather(*tuple(main._background_workers)), timeout=5)
        self.assertEqual(main._tasks[task_id]['status'], 'completed')
        self.assertEqual(main._tasks[task_id]['result']['deferred_failures'], [1])
        steward.assert_awaited_once()
        self.assertEqual(len(self.extractor.seen), 3)

    async def test_large_legacy_document_finishes_backfill_and_is_not_reprocessed(self):
        from app.extractor import EntityExtractor
        from tests.test_extraction import CompletionClient
        tail = "Premium: 125.00 USD."
        source = ("Blank filler. " * 100000)[:1_211_567 - len(tail)] + tail
        self.paperless.documents[1] = document(content=source)
        self.existing()
        self.embeddings.last_sync = datetime(2026, 8, 1, tzinfo=timezone.utc)
        client = CompletionClient()
        with patch.object(pipeline, "extractor", EntityExtractor(client)):
            result = await pipeline.sync_documents()
            self.assertEqual(result["errors"], 0)
            self.assertTrue(result["checkpoint_advanced"])
            self.assertEqual(result["processed"], 1)
            coverage = self.graph.documents[1]["extraction_metadata"]["extraction_coverage"]
            self.assertEqual(coverage["status"], "complete")
            self.assertEqual(coverage["covered_characters"], len(source))
            self.assertEqual(coverage["windows"][-1]["end"], len(source))
            self.assertTrue(any(tail in chunk for chunk in self.embeddings.chunks.values()))
            provenance = self.graph.documents[1]["extraction_metadata"]["metadata_evidence"]
            self.assertTrue(any(span["start"] > 359_200 and source[span["start"]:span["end"]] == span["quote"]
                                for window in provenance.values() for span in window.get("premium", [])))
            self.assertEqual(self.embeddings.fingerprints[1],
                             PaperlessClient.ingestion_fingerprint(self.paperless.documents[1]))
            self.assertEqual((await pipeline.sync_documents())["processed"], 0)

    async def test_returned_resolution_errors_fail_reindex_without_advancing_checkpoint(self):
        previous = self.embeddings.last_sync
        async def failed_resolution():
            return {"total_merged": 0, "errors": ["Synthetic merge failure"]}
        self.resolver.resolve_all_entities = failed_resolution
        result = await pipeline.reindex_all()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["errors"], 1)
        self.assertFalse(result["checkpoint_advanced"])
        self.assertEqual(self.embeddings.last_sync, previous)
        self.assertIn("Synthetic merge failure", result["postprocess_errors"][0])

    async def test_metadata_corrections_refresh_index_without_changing_ocr_hash(self):
        await pipeline.sync_documents()
        original_hash = self.embeddings.hashes[1]
        self.paperless.documents[1].update(title="Corrected title", created="2026-03-01")
        # Reconciliation must find metadata drift even behind a prior checkpoint.
        result = await pipeline.sync_documents()
        self.assertEqual(result["processed"], 1)
        self.assertEqual(self.graph.documents[1]["title"], "Corrected title")
        self.assertEqual(self.graph.documents[1]["date"], "2026-03-01")
        self.assertIn("Corrected title", self.embeddings.chunks[1, 0])
        self.assertEqual(self.embeddings.hashes[1], original_hash)
        self.assertEqual((await pipeline.sync_documents())["processed"], 0)

    async def test_legacy_completion_without_metadata_fingerprint_is_reconciled(self):
        self.existing()
        self.embeddings.last_sync = datetime(2026, 8, 1, tzinfo=timezone.utc)
        self.assertEqual((await pipeline.sync_documents())["processed"], 1)

    async def test_primary_model_change_reconciles_once_without_changing_ocr_identity(self):
        from app.config import settings
        with patch.object(settings, "gemini_model", "gemini-3.5-flash"):
            await pipeline.sync_documents()
        previous_hash = self.embeddings.hashes[1]
        previous_fingerprint = self.embeddings.fingerprints[1]
        with patch.object(settings, "gemini_model", "gemini-3.8-flash"):
            result = await pipeline.sync_documents()
            self.assertEqual(result["errors"], 0)
            self.assertEqual(result["processed"], 1)
            self.assertEqual(self.embeddings.hashes[1], previous_hash)
            self.assertNotEqual(self.embeddings.fingerprints[1], previous_fingerprint)
            self.assertEqual((await pipeline.sync_documents())["processed"], 0)

    async def test_freshness_exposes_metadata_drift_behind_checkpoint(self):
        import httpx
        import app.main as main
        from unittest.mock import AsyncMock
        await pipeline.sync_documents()
        self.paperless.documents[1]["title"] = "Corrected after index"
        with patch.object(main, "paperless_client", self.paperless), \
             patch.object(main, "embeddings_store", self.embeddings), \
             patch.object(main.graph_store, "get_all_document_ids", AsyncMock(return_value={1})), \
             patch.object(main.graph_store, "get_counts", AsyncMock(return_value={"documents": 1})), \
             patch.object(main, "_freshness_cache", None):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                response = await client.get("/freshness", params={"force": "true"})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()["stale"])
        self.assertEqual(response.json()["drift"]["changed_since_index"][0]["id"], 1)

    async def test_current_document_after_sync_checkpoint_needs_no_drift_repair(self):
        import httpx
        import app.main as main
        from unittest.mock import AsyncMock
        await pipeline.sync_documents()
        self.embeddings.last_sync = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.paperless.documents[1]["modified"] = "2026-09-08T12:00:00+00:00"
        original_checkpoint = self.embeddings.last_sync
        with patch.object(main, "paperless_client", self.paperless), \
             patch.object(main, "embeddings_store", self.embeddings), \
             patch.object(main.graph_store, "get_all_document_ids", AsyncMock(return_value={1})), \
             patch.object(main.graph_store, "get_counts", AsyncMock(return_value={"documents": 1})), \
             patch.object(main, "_freshness_cache", None), \
             patch.object(main, "_tasks", {}), \
             patch.object(main, "_cancel_events", {}), \
             patch.object(main, "_start_background_worker", side_effect=lambda worker: worker.close()) as start_worker:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                response = await client.get("/freshness", params={"force": "true"})
                self.assertEqual(response.status_code, 200)
                snapshot = response.json()
                self.assertEqual(snapshot["modified_after_last_sync_documents"], 1)
                self.assertEqual(snapshot["changed_since_index_documents"], 0)
                self.assertFalse(snapshot["stale"])
                repair = await client.post("/freshness/repair")
                self.assertEqual(repair.status_code, 200)
                self.assertEqual(repair.json()["status"], "noop")
                self.assertEqual(repair.json()["task_id"], "")
                start_worker.assert_not_called()
                # A real metadata change must still admit the affected source.
                self.paperless.documents[1]["title"] = "Corrected after repair"
                changed = await client.get("/freshness", params={"force": "true"})
                self.assertTrue(changed.json()["stale"])
                repair = await client.post("/freshness/repair")
                self.assertEqual(repair.status_code, 200)
                self.assertEqual(repair.json()["status"], "started")
                self.assertEqual(main._tasks[repair.json()["task_id"]]["target_doc_ids"], [1])
                start_worker.assert_called_once()
        self.assertEqual(self.embeddings.last_sync, original_checkpoint)

    async def test_drift_repair_samples_each_category_separately(self):
        import httpx
        import app.main as main
        from unittest.mock import AsyncMock
        limit = main.FRESHNESS_SAMPLE_LIMIT
        ids = range(1, 2 * limit + 1)
        self.paperless = PaperlessFixture([document(doc_id) for doc_id in ids])
        for doc in self.paperless.documents.values():
            self.embeddings.hashes[doc['id']] = 'hash'
            self.embeddings.fingerprints[doc['id']] = PaperlessClient.ingestion_fingerprint(doc)
        # Disjoint drift: the first half lacks embeddings, the second half lacks graph nodes.
        self.embeddings.chunks = {(doc_id, 0): 'chunk' for doc_id in ids if doc_id > limit}
        with patch.object(main, "paperless_client", self.paperless), \
             patch.object(main, "embeddings_store", self.embeddings), \
             patch.object(main.graph_store, "get_all_document_ids", AsyncMock(return_value=set(range(1, limit + 1)))), \
             patch.object(main.graph_store, "get_counts", AsyncMock(return_value={"documents": limit})), \
             patch.object(main, "_freshness_cache", None), \
             patch.object(main, "_tasks", {}), \
             patch.object(main, "_cancel_events", {}), \
             patch.object(main, "_start_background_worker", side_effect=lambda worker: worker.close()):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                repair = await client.post("/freshness/repair")
                self.assertEqual(repair.json()["status"], "started")
                self.assertEqual(main._tasks[repair.json()["task_id"]]["target_doc_ids"], list(ids))

    async def test_guardrails_reports_drift_alerts_for_cluster_health_monitoring(self):
        # homelab-health-alerts polls this exact URL and filters alerts by `type`.
        import httpx
        import app.main as main
        from unittest.mock import AsyncMock
        url = "/ops/guardrails?force=true&allowed_doc_drift=0&check_model=false&check_logs=false"
        await pipeline.sync_documents()
        self.embeddings.last_sync = datetime.now(timezone.utc)
        graph_ids = AsyncMock(return_value={1})
        with patch.object(main, "paperless_client", self.paperless), \
             patch.object(main, "embeddings_store", self.embeddings), \
             patch.object(main.graph_store, "get_all_document_ids", graph_ids), \
             patch.object(main.graph_store, "get_counts", AsyncMock(return_value={"documents": 1})), \
             patch.object(main, "_freshness_cache", None):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                healthy = (await client.get(url)).json()
                graph_ids.return_value = set()
                drifted = (await client.get(url)).json()
        self.assertEqual((healthy["status"], healthy["alerts"]), ("ok", []))
        self.assertEqual(drifted["status"], "alerting")
        self.assertEqual([alert["type"] for alert in drifted["alerts"]], ["doc_id_drift"])

    async def test_scan_watermark_retains_changes_made_during_processing(self):
        self.extractor.started, self.extractor.release = asyncio.Event(), asyncio.Event()
        running = asyncio.create_task(pipeline.sync_documents())
        await self.extractor.started.wait()
        changed = 'Source statement amount $35.'
        self.paperless.documents[1].update(content=changed, modified=datetime.now(timezone.utc).isoformat())
        self.extractor.release.set()
        first = await running
        self.assertEqual(self.embeddings.last_sync.isoformat(), first['scan_started_at'])
        self.extractor.started = None
        second = await pipeline.sync_documents()
        self.assertEqual(second['processed'], 1)
        self.assertEqual(self.embeddings.hashes[1], PaperlessClient.content_hash(changed))

    async def test_missing_derived_state_recovers_old_documents(self):
        for missing in ('graph', 'chunks', 'hash'):
            with self.subTest(missing=missing):
                self.existing()
                self.embeddings.last_sync = datetime(2026, 8, 1, tzinfo=timezone.utc)
                if missing == 'graph': self.graph.documents.clear()
                if missing == 'chunks': self.embeddings.chunks.clear()
                if missing == 'hash': self.embeddings.hashes.clear()
                result = await pipeline.sync_documents()
                self.assertEqual(result['processed'], 1)
                self.assertIn(1, self.graph.documents)
                self.assertIn((1, 0), self.embeddings.chunks)
                self.assertIn(1, self.embeddings.hashes)

    async def test_preparation_failures_preserve_existing_graph_and_chunks(self):
        for stage in ('classify', 'extract', 'coverage', 'vector'):
            with self.subTest(stage=stage):
                self.existing()
                self.classifier.fail = stage == 'classify'
                self.extractor.fail = stage == 'extract'
                self.extractor.coverage = 'partial' if stage == 'coverage' else 'complete'
                self.embeddings.fail_generate = stage == 'vector'
                result = await pipeline.reindex_document(1)
                self.assertEqual(result['status'], 'error')
                self.assertEqual(self.graph.documents[1]['title'], 'Existing usable document')
                self.assertEqual(self.embeddings.chunks[1, 0], 'Existing usable chunk')
                self.assertNotIn(1, self.embeddings.hashes)
                self.assertEqual(self.graph.deleted, [])

    async def test_failed_targeted_preparation_retries_in_later_sync(self):
        self.existing()
        self.embeddings.last_sync = datetime(2026, 8, 1, tzinfo=timezone.utc)
        self.extractor.fail = True
        self.assertEqual((await pipeline.reindex_document(1))['status'], 'error')
        self.extractor.fail = False
        self.assertEqual((await pipeline.sync_documents())['processed'], 1)

    async def test_persistent_adaptive_truncation_never_commits_or_replaces_old_index(self):
        from app.extractor import EntityExtractor
        from tests.test_extraction import CompletionClient
        self.existing()
        self.paperless.documents[1] = document(content="Alice Example " * 40)
        previous_checkpoint = self.embeddings.last_sync
        client = CompletionClient()
        client.finish_reason = "length"
        with patch.object(pipeline, "extractor", EntityExtractor(
                client, window_characters=600, overlap_characters=40, minimum_split_characters=180)):
            result = await pipeline.reindex_document(1)
        self.assertEqual(result["status"], "error")
        self.assertEqual(self.graph.documents[1]["title"], "Existing usable document")
        self.assertEqual(self.embeddings.chunks[1, 0], "Existing usable chunk")
        self.assertNotIn(1, self.embeddings.hashes)
        self.assertNotIn(1, self.embeddings.fingerprints)
        self.assertEqual(self.graph.deleted, [])
        self.assertEqual(self.embeddings.last_sync, previous_checkpoint)
        self.assertLessEqual(len(client.calls), 15)

    async def test_bad_pass_envelope_never_replaces_old_index_or_commits_hash(self):
        from app.extractor import EntityExtractor
        from tests.test_extraction import CompletionClient

        for stage in STAGES:
            for bad in ({}, [], {"metadata": {}, "evidence": ["bad-row"]}):
                with self.subTest(stage=stage, bad=bad):
                    self.paperless.documents[1] = document(content=SOURCE)
                    self.existing()
                    self.embeddings.fingerprints[1] = "previous-completion"
                    previous_checkpoint = self.embeddings.last_sync
                    self.embeddings.writes.clear()
                    wire = SDKWire(CompletionClient({stage: bad}), cached=True)
                    async with wire.client() as client:
                        with patch.object(pipeline, "extractor", EntityExtractor(client)):
                            result = await pipeline.reindex_document(1)
                    self.assertEqual(result["status"], "error")
                    self.assertEqual(self.graph.documents[1]["title"], "Existing usable document")
                    self.assertEqual(self.embeddings.chunks[1, 0], "Existing usable chunk")
                    # Forced reindex deliberately removes the old completion marker;
                    # failed preparation must never commit a replacement marker.
                    self.assertNotIn(1, self.embeddings.hashes)
                    self.assertNotIn(1, self.embeddings.fingerprints)
                    self.assertEqual(self.graph.deleted, [])
                    self.assertEqual(self.embeddings.last_sync, previous_checkpoint)
                    self.assertEqual(self.embeddings.writes, [("delete_hash", 1)])
                    self.assertEqual(wire.counts()[stage], 3)
                    self.assertEqual(len(wire.requests), STAGES.index(stage) + 3)

    async def test_partial_storage_write_is_uncommitted_and_retry_converges(self):
        for store in ('graph', 'chunks'):
            with self.subTest(store=store):
                self.existing()
                self.graph.fail_create = store == 'graph'
                self.embeddings.fail_store = store == 'chunks'
                self.embeddings.last_sync = datetime(2026, 8, 1, tzinfo=timezone.utc)
                result = await pipeline.reindex_document(1)
                self.assertEqual(result['status'], 'error')
                self.assertNotIn(1, self.embeddings.hashes)
                self.assertTrue(self.invalidations)
                self.graph.fail_create = self.embeddings.fail_store = False
                self.assertEqual((await pipeline.sync_documents())['processed'], 1)
                self.assertEqual(self.embeddings.writes[-1], ('commit_hash', 1))

    async def test_answers_cached_during_replacement_are_invalidated_on_success_and_failure(self):
        self.embeddings.during_store = lambda: self.cached_answers.update(question='intermediate answer')
        for fail in (False, True):
            with self.subTest(fail=fail):
                self.existing()
                self.embeddings.fail_store = fail
                result = await pipeline.reindex_document(1)
                self.assertEqual(result['status'], 'error' if fail else 'processed')
                self.assertEqual(self.cached_answers, {})

    async def test_deletion_failure_retains_checkpoint_and_retries_orphan_stores(self):
        self.existing()
        self.paperless.documents.clear()
        previous = self.embeddings.last_sync
        self.graph.fail_delete = True
        result = await pipeline.sync_documents()
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(self.embeddings.last_sync, previous)
        self.graph.fail_delete = False
        self.graph.documents.clear()  # simulate graph deletion committed separately
        result = await pipeline.sync_documents()
        self.assertEqual(result['deleted'], 1)
        self.assertEqual(self.embeddings.chunks, {})
        self.assertEqual(self.embeddings.hashes, {})

    async def test_sync_keeps_document_missed_when_pagination_changes(self):
        for change, missing_id in [('edit', 2), ('delete', 4)]:
            with self.subTest(change=change):
                self.paperless.documents = {i: document(i) for i in range(1, 7)}
                self.existing(missing_id)

                async def page(modified_after=None, page=1, page_size=50, cancel_event=None):
                    if page == 1:
                        ids = [6, 5]
                        first_page = [copy.deepcopy(self.paperless.documents[i]) for i in ids]
                        if change == 'edit':
                            self.paperless.documents[2]['modified'] = '2026-03-01T00:00:00+00:00'
                        else:
                            del self.paperless.documents[6]
                        return {'results': first_page, 'next': True}
                    elif page == 2:
                        ids = [5, 4] if change == 'edit' else [3, 2]
                    else:
                        ids = [3, 1] if change == 'edit' else [1]
                    return {'results': [copy.deepcopy(self.paperless.documents[i]) for i in ids],
                            'next': page < 3}

                fetch = PaperlessClient.get_all_documents.__get__(self.paperless)
                with patch.object(self.paperless, 'get_all_documents', fetch), \
                     patch.object(self.paperless, 'get_documents', page, create=True):
                    result = await pipeline.sync_documents()
                self.assertEqual(result['deleted'], 0)
                self.assertIn(missing_id, self.graph.documents)
                self.assertIn(missing_id, self.embeddings.hashes)
                self.assertIn((missing_id, 0), self.embeddings.chunks)
                self.assertTrue(any(r['doc_id'] == missing_id and r['status'] == 'skipped'
                                    for r in result['results']))

    async def test_sync_and_freshness_repair_confirm_snapshot_absence(self):
        from app import main
        request = httpx.Request('GET', 'http://paperless.test/api/documents/1/')
        cases = [('live', document(), 'skipped'),
                 ('held', dict(document(), tags=[99]), 'processed'),
                 ('snapshot-held', None, 'processed'),
                 ('missing', httpx.HTTPStatusError('missing', request=request,
                             response=httpx.Response(404)), 'processed'),
                 ('server', httpx.HTTPStatusError('unavailable', request=request,
                            response=httpx.Response(503)), 'error'),
                 ('auth', httpx.HTTPStatusError('unauthorized', request=request,
                          response=httpx.Response(401)), 'error'),
                 ('timeout', httpx.ReadTimeout('timeout'), 'error'),
                 ('other', ValueError('invalid response'), 'error')]
        for repair in (False, True):
            for name, outcome, expected in cases:
                with self.subTest(repair=repair, outcome=name):
                    self.existing()
                    self.graph.deleted.clear()
                    previous = self.embeddings.last_sync
                    lookup = AsyncMock(side_effect=outcome) if isinstance(outcome, Exception) else AsyncMock(return_value=outcome)
                    snapshot = [dict(document(), tags=[99])] if name == 'snapshot-held' else []
                    with patch.object(self.paperless, 'get_all_documents', AsyncMock(return_value=snapshot)), \
                         patch.object(self.paperless, 'get_document', lookup):
                        if repair:
                            main._tasks.clear()
                            main._cancel_events.clear()
                            drift = {key: [] for key in ('missing_from_graph', 'missing_embeddings',
                                     'missing_hashes', 'changed_since_index', 'extra_embeddings',
                                     'extra_hashes', 'held_by_skip_tag')}
                            drift['extra_in_graph'] = [1]
                            drift['held_by_skip_tag'] = [{'id': 1}] if snapshot else []
                            with patch.object(main, '_freshness_snapshot', AsyncMock(return_value={'drift': drift})), \
                                 patch.object(main, 'invalidate_on_sync', lambda: None):
                                response = await main.repair_freshness_drift()
                                await asyncio.wait_for(asyncio.gather(*tuple(main._background_workers)), timeout=5)
                                result = main._tasks[response.task_id]['result']
                        else:
                            result = await pipeline.sync_documents()
                    if snapshot:
                        lookup.assert_not_awaited()
                    else:
                        lookup.assert_awaited_once_with(1)
                    self.assertEqual(result['results'][0]['status'], expected)
                    self.assertEqual(self.graph.deleted, [1] if expected == 'processed' else [])
                    for store in (self.graph.documents, self.embeddings.hashes):
                        self.assertEqual(1 in store, expected != 'processed')
                    self.assertEqual((1, 0) in self.embeddings.chunks, expected != 'processed')
                    if expected == 'error':
                        self.assertEqual(result['errors'], 1)
                        self.assertEqual(self.embeddings.last_sync, previous)

    async def test_full_reindex_does_not_clear_old_data_before_preparation(self):
        self.existing()
        self.extractor.fail = True
        result = await pipeline.reindex_all()
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(self.graph.documents[1]['title'], 'Existing usable document')
        self.assertEqual(self.graph.deleted, [])

    async def test_sync_refreshes_empty_skip_tags_and_purges_newly_held_document(self):
        client = PaperlessClient()
        tags = []
        client.get_all_tags = AsyncMock(side_effect=lambda **_: list(tags))
        client.get_all_documents = self.paperless.get_all_documents
        client.get_document = self.paperless.get_document
        with patch.object(pipeline, 'paperless_client', client):
            self.assertEqual((await pipeline.sync_documents())['processed'], 1)
            tags.append({'id': 42, 'name': 'needs-review'})
            self.paperless.documents[1]['tags'] = [42]
            result = await pipeline.sync_documents()
        self.assertEqual(result['held'], 1)
        self.assertEqual(result['deleted'], 1)
        self.assertFalse(self.graph.documents or self.embeddings.chunks or self.embeddings.hashes)
        self.assertEqual(client.get_all_tags.await_count, 2)

    async def test_sync_keeps_refreshed_tags_for_processing_and_purge_checks(self):
        self.existing()
        self.paperless.documents[1]['tags'] = [42]
        self.paperless.documents[2] = document(2)
        client = PaperlessClient()
        client.get_all_tags = AsyncMock(return_value=[{'id': 42, 'name': 'needs-review'}])
        client.get_document = self.paperless.get_document

        async def snapshot(**kwargs):
            # Another caller refreshes the shared cache while this run scans.
            client._skip_tag_ids = {88}
            return [dict(document(2), tags=[88])]

        client.get_all_documents = snapshot
        with patch.object(pipeline, 'paperless_client', client):
            result = await pipeline.sync_documents()
        self.assertEqual(result['processed'], 1)
        self.assertEqual(result['deleted'], 1)
        self.assertIn(2, self.graph.documents)
        self.assertNotIn(1, self.graph.documents)
        self.assertEqual(client.get_all_tags.await_count, 1)

    async def test_freshness_refreshes_tags_for_each_new_snapshot(self):
        from app import main
        client = PaperlessClient()
        tags = []
        client.get_all_tags = AsyncMock(side_effect=lambda **_: list(tags))
        client.get_all_documents = self.paperless.get_all_documents
        self.graph.get_counts = AsyncMock(return_value={'documents': 0})
        with patch.object(main, 'paperless_client', client), \
             patch.object(main, 'graph_store', self.graph), \
             patch.object(main, 'embeddings_store', self.embeddings), \
             patch.object(main, '_freshness_cache', None), \
             patch.object(main, '_freshness_cache_at', 0):
            first = await main._freshness_snapshot(force=True)
            tags.append({'id': 42, 'name': 'needs-review'})
            self.paperless.documents[1]['tags'] = [42]
            second = await main._freshness_snapshot(force=True)
        self.assertEqual(first['paperless_documents'], 1)
        self.assertEqual(second['paperless_documents'], 0)
        self.assertEqual(second['skip_tag_documents'], 1)
        self.assertEqual(client.get_all_tags.await_count, 2)

    def serve_status(self, main):
        """Point the app's status and freshness reads at the fixtures, with no snapshot stored."""
        stack = ExitStack()
        self.addCleanup(stack.close)
        for name, value in [('paperless_client', self.paperless), ('embeddings_store', self.embeddings),
                            ('_freshness_cache', None), ('_freshness_cache_at', 0.0), ('_freshness_scan', None),
                            ('get_all_cache_stats', lambda: {})]:
            stack.enter_context(patch.object(main, name, value))
        for name in ('get_embedding_count', 'get_entity_embedding_count', 'get_docs_with_embeddings_count'):
            stack.enter_context(patch.object(self.embeddings, name, AsyncMock(return_value=0), create=True))
        stack.enter_context(patch.object(main.graph_store, 'get_all_document_ids', AsyncMock(return_value={1})))
        stack.enter_context(patch.object(main.graph_store, 'get_counts', AsyncMock(return_value={'documents': 1})))

    def hold_listing(self):
        """Make each Paperless listing wait for `release.set()` after it has read the documents."""
        release, listing = asyncio.Event(), self.paperless.get_all_documents

        async def held(*args, **kwargs):
            documents = await listing(*args, **kwargs)
            await release.wait()
            return documents

        self.paperless.get_all_documents = held
        return release

    async def test_status_polling_reuses_the_snapshot_without_listing_paperless(self):
        from app import main
        await pipeline.sync_documents()
        self.paperless.fetches.clear()
        self.serve_status(main)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
            first = (await client.get('/status')).json()
            self.assertEqual(len(self.paperless.fetches), 1)
            self.assertEqual(first['freshness']['paperless_documents'], 1)
            # Five minutes of 10-second polls, long after the snapshot's refresh time.
            with patch.object(main, '_freshness_cache_at', main._freshness_cache_at - 3600):
                polls = [(await client.get('/status')).json() for _ in range(30)]
        self.assertEqual(len(self.paperless.fetches), 1)
        self.assertTrue(all(poll['status'] == 'healthy' for poll in polls))
        self.assertTrue(polls[-1]['freshness']['refresh_due'])
        self.assertGreaterEqual(polls[-1]['freshness']['age_seconds'], 3600)
        self.assertEqual(polls[-1]['freshness']['checked_at'], first['freshness']['checked_at'])

    async def test_freshness_endpoint_still_refreshes_an_expired_snapshot(self):
        from app import main
        await pipeline.sync_documents()
        self.paperless.fetches.clear()
        self.serve_status(main)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
            await client.get('/freshness')
            await client.get('/freshness')
            self.assertEqual(len(self.paperless.fetches), 1)
            del self.paperless.documents[1]
            with patch.object(main, '_freshness_cache_at', main._freshness_cache_at - 3600):
                refreshed = (await client.get('/freshness')).json()
        self.assertEqual(len(self.paperless.fetches), 2)
        self.assertEqual(refreshed['paperless_documents'], 0)
        self.assertFalse(refreshed['refresh_due'])

    async def test_changing_the_graph_costs_one_listing_not_one_per_poll(self):
        from app import main
        await pipeline.sync_documents()
        self.paperless.fetches.clear()
        self.serve_status(main)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
            await client.get('/status')
            main._clear_freshness_cache()
            for _ in range(5):
                await client.get('/status')
        self.assertEqual(len(self.paperless.fetches), 2)

    async def test_cold_status_reads_share_one_scan(self):
        from app import main
        await pipeline.sync_documents()
        self.paperless.fetches.clear()
        self.serve_status(main)
        release = self.hold_listing()
        reads = [asyncio.create_task(main._freshness_snapshot(any_age=True)) for _ in range(5)]
        await asyncio.sleep(0.05)
        release.set()
        snapshots = await asyncio.gather(*reads)
        self.assertEqual(len(self.paperless.fetches), 1)
        self.assertEqual({snapshot['checked_at'] for snapshot in snapshots}, {snapshots[0]['checked_at']})

    async def test_forced_refresh_waits_out_an_older_scan_and_returns_current_drift(self):
        from app import main
        await pipeline.sync_documents()
        self.paperless.fetches.clear()
        self.serve_status(main)
        release = self.hold_listing()
        cold = asyncio.create_task(main._freshness_snapshot(any_age=True))
        await asyncio.sleep(0.05)
        # The cold scan has read Paperless. This deletion happens after that read.
        del self.paperless.documents[1]
        forced = [asyncio.create_task(main._freshness_snapshot(force=True)) for _ in range(3)]
        await asyncio.sleep(0.05)
        release.set()
        cold_snapshot, *forced_snapshots = await asyncio.gather(cold, *forced)
        self.assertEqual(cold_snapshot['paperless_documents'], 1)
        self.assertEqual([snapshot['paperless_documents'] for snapshot in forced_snapshots], [0, 0, 0])
        self.assertEqual(len(self.paperless.fetches), 2)

    async def test_a_failed_scan_reaches_every_waiter_and_is_not_stored(self):
        from app import main
        self.serve_status(main)
        release = asyncio.Event()
        calls = []

        async def failing(*args, **kwargs):
            calls.append(1)
            await release.wait()
            raise httpx.ConnectError('paperless down')

        self.paperless.get_all_documents = failing
        reads = [asyncio.create_task(main._freshness_snapshot(any_age=True)) for _ in range(3)]
        await asyncio.sleep(0.05)
        release.set()
        results = await asyncio.gather(*reads, return_exceptions=True)
        self.assertTrue(all(isinstance(result, httpx.ConnectError) for result in results))
        self.assertEqual(len(calls), 1)
        self.assertIsNone(main._freshness_cache)

    async def test_a_scan_that_began_before_a_graph_change_is_not_stored(self):
        from app import main
        await pipeline.sync_documents()
        self.serve_status(main)
        release = self.hold_listing()
        scan = asyncio.create_task(main._freshness_snapshot(any_age=True))
        await asyncio.sleep(0.05)
        main._clear_freshness_cache()
        # A read that starts after the change must not take the older scan's result.
        del self.paperless.documents[1]
        later = asyncio.create_task(main._freshness_snapshot(any_age=True))
        await asyncio.sleep(0.05)
        release.set()
        self.assertEqual((await scan)['paperless_documents'], 1)
        self.assertEqual((await later)['paperless_documents'], 0)
        self.assertEqual(main._freshness_cache['paperless_documents'], 0)

    async def test_skip_tag_purges_all_derived_state(self):
        self.existing()
        self.paperless.documents[1]['tags'] = [99]
        result = await pipeline.sync_documents()
        self.assertEqual(result['deleted'], 1)
        self.assertFalse(self.graph.documents or self.embeddings.chunks or self.embeddings.hashes)
        self.assertGreater(self.resolver.hydrated, 0)

    async def test_coverage_and_complete_source_text_are_persisted(self):
        self.paperless.documents[1]['content'] = 'Instructional heading\n' + 'Some boilerplate. ' * 300 + '\nOnly tail fact: $41.'
        result = await pipeline.reindex_document(1)
        self.assertEqual(result['status'], 'processed')
        metadata = self.graph.documents[1]['extraction_metadata']
        self.assertEqual(metadata['extraction_coverage']['status'], 'complete')
        self.assertIn('Only tail fact: $41.', '\n'.join(self.embeddings.chunks.values()))
        self.assertTrue(self.invalidations)

    async def test_metadata_only_vector_failure_preserves_old_index(self):
        self.existing()
        self.paperless.documents[1]['content'] = ''
        self.embeddings.fail_generate = True
        result = await pipeline.reindex_document(1)
        self.assertEqual(result['status'], 'error')
        self.assertEqual(self.graph.documents[1]['title'], 'Existing usable document')
        self.assertEqual(self.embeddings.chunks[1, 0], 'Existing usable chunk')
        self.embeddings.fail_generate = False
        result = await pipeline.reindex_document(1)
        self.assertEqual(result['status'], 'processed')
        self.assertEqual(result['doc_type'], 'no_content')
        self.assertIn('No OCR content', self.embeddings.chunks[1, 0])

    async def test_already_cancelled_reindex_preserves_existing_indexes(self):
        self.existing()
        cancel = asyncio.Event()
        cancel.set()
        result = await pipeline.reindex_all(cancel_event=cancel)
        self.assertEqual(result['status'], 'cancelled')
        self.assertEqual(self.graph.documents[1]['title'], 'Existing usable document')
        self.assertEqual(self.graph.deleted, [])
        self.assertIn(1, self.embeddings.hashes)

    async def test_cancel_between_a_listing_failure_and_its_retry_keeps_the_cancelled_result(self):
        calls = []

        def unavailable(request):
            calls.append(request)
            return httpx.Response(503)

        real = PaperlessClient()
        real.RETRY_BACKOFF_SECONDS = 60
        real._client = httpx.AsyncClient(transport=httpx.MockTransport(unavailable))
        self.paperless.get_all_documents = real.get_all_documents
        cancel = asyncio.Event()
        old = self.embeddings.last_sync
        running = asyncio.create_task(pipeline.sync_documents(cancel_event=cancel))
        async with asyncio.timeout(2):
            while not calls:
                await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        cancel.set()
        result = await asyncio.wait_for(running, 2)
        self.assertEqual(len(calls), 1)
        self.assertEqual((result['status'], result['cancelled'], result['total'], result['errors']),
                         ('cancelled', True, 0, 0))
        self.assertFalse(result['checkpoint_advanced'])
        self.assertEqual(self.embeddings.last_sync, old)
        self.assertEqual(self.graph.deleted, [])

    async def test_cancel_between_a_skip_tag_failure_and_its_retry_keeps_the_cancelled_result(self):
        calls = []

        def unavailable(request):
            calls.append(request)
            return httpx.Response(503)

        real = PaperlessClient()
        real.RETRY_BACKOFF_SECONDS = 60
        real._client = httpx.AsyncClient(transport=httpx.MockTransport(unavailable))
        self.paperless.get_skip_tag_ids = real.get_skip_tag_ids
        cancel = asyncio.Event()
        running = asyncio.create_task(pipeline.sync_documents(cancel_event=cancel))
        async with asyncio.timeout(2):
            while not calls:
                await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        cancel.set()
        result = await asyncio.wait_for(running, 2)
        self.assertEqual(len(calls), 1)
        self.assertEqual((result['status'], result['total'], result['errors']), ('cancelled', 0, 0))
        self.assertFalse(result['checkpoint_advanced'])

    async def test_batch_progress_keeps_titles_and_errors_with_the_finishing_document(self):
        from app import main
        task = {'status': 'running'}
        release = asyncio.Event()

        async def finish_in_reverse(doc, **kwargs):
            if doc['id'] == 1:
                await release.wait()
                self.assertEqual(task['current_doc'], 'Document 1')
                return {'doc_id': 1, 'status': 'error', 'error': 'unreadable'}
            release.set()
            return {'doc_id': 2, 'status': 'processed', 'chunks': 9, 'entities_extracted': 0}

        with patch.object(main, '_tasks', {'test': task}), patch.object(main, '_last_failed_extraction', None), \
             patch.object(pipeline.settings, 'max_concurrent_docs', 2), patch.object(pipeline, 'process_document', finish_in_reverse):
            results = await pipeline._process_document_batch(
                [document(1), document(2)], set(), main._make_progress_callback('test'), asyncio.Event(), set())
            self.assertEqual([r['doc_id'] for r in results], [1, 2])
            self.assertEqual([r['title'] for r in task['recent_results']], ['Document 2', 'Document 1'])
            self.assertEqual(main._last_failed_extraction['title'], 'Document 1')
            self.assertEqual(main._last_failed_extraction['error'], 'unreadable')
            self.assertEqual(task['current_doc'], '')

    async def test_record_only_document_warns_about_missing_named_entities(self):
        # Documents counts non-document nodes, including records. A record alone
        # must not hide an empty name extraction from the operator.
        async def record(*args, bindings):
            bindings.records.append(('record-1', 'Statement', 'FinancialItem', 'Statement amount'))

        with patch.object(pipeline, '_process_extraction', record), \
             patch.object(self.embeddings, 'store_entity_embedding', AsyncMock(), create=True), \
             self.assertLogs(pipeline.logger, 'WARNING') as logs:
            result = await pipeline.process_document(document())
        self.assertEqual(result['status'], 'processed')
        self.assertEqual(result['entities_extracted'], 1)
        self.assertTrue(any('Doc 1: no named entities extracted' in line for line in logs.output))

    async def test_progress_counts_distinct_indexed_entities_and_links_instead_of_fields_and_chunks(self):
        from app import main
        task = {'status': 'running'}
        source = 'Rowan Vale directed Vale Works.'
        self.paperless.documents[1] = document(content=source)
        extraction = await self.extractor.extract('', source, 'generic')
        spans = [{'start': 0, 'end': len(source), 'quote': source}]
        extraction.update(date='2026-01-01', all_entities=[
            {'name': 'Rowan Vale', 'type': 'Person', 'evidence': spans},
            {'name': 'Vale Works', 'type': 'Organization', 'evidence': spans},
            {'name': 'Rowan Vale', 'type': 'Person', 'evidence': spans},
        ])
        with patch.object(main, '_tasks', {'test': task}), patch.object(main, '_last_failed_extraction', None), \
             patch.object(self.extractor, 'extract', AsyncMock(return_value=extraction)), \
             patch.object(self.resolver, 'resolve', AsyncMock(side_effect=lambda name, *a, **kw: name), create=True), \
             patch.object(self.embeddings, 'store_entity_embedding', AsyncMock(), create=True):
            results = await pipeline.sync_documents(progress_callback=main._make_progress_callback('test'))
        entry = task['recent_results'][0]
        self.assertEqual(entry['status'], 'processed')
        self.assertEqual((entry['entities'], entry['relationships']), (2, 2))
        self.assertEqual(results['avg_entities_per_doc'], 2)
        self.assertEqual(results['results'], [{'doc_id': 1, 'status': 'processed', 'doc_type': 'generic',
                                               'entities_extracted': 2, 'chunks': 1, 'confidence': 0.9}])

    async def test_cancelled_skips_preserve_an_unresolved_failure_and_name_the_skipped_document(self):
        from app import main
        failure = {'doc_id': 2, 'title': 'Document 2', 'error': 'unreadable'}
        task = {'current_doc': 'Document 1'}
        cancel = asyncio.Event()
        cancel.set()
        with patch.object(main, '_tasks', {'test': task}), patch.object(main, '_last_failed_extraction', failure):
            await pipeline._process_document_batch(
                [document(2)], set(), main._make_progress_callback('test'), cancel, set())
            self.assertEqual(main._last_failed_extraction, failure)
            self.assertEqual(task['recent_results'][0]['title'], 'Document 2')

    async def test_owner_cancellation_also_drains_admitted_writer(self):
        self.extractor.started, self.extractor.release = asyncio.Event(), asyncio.Event()
        running = asyncio.create_task(pipeline.sync_documents())
        await self.extractor.started.wait()
        running.cancel()
        await asyncio.sleep(0)
        running.cancel()
        await asyncio.sleep(0)
        self.assertFalse(running.done())
        self.extractor.release.set()
        with self.assertRaises(asyncio.CancelledError):
            await running
        self.assertIn(1, self.embeddings.hashes)

    async def test_cancellation_drains_active_document_and_retries_pending_document(self):
        self.paperless.documents[2] = document(2)
        self.extractor.started, self.extractor.release = asyncio.Event(), asyncio.Event()
        cancel = asyncio.Event()
        old = self.embeddings.last_sync
        running = asyncio.create_task(pipeline.sync_documents(cancel_event=cancel))
        await self.extractor.started.wait()
        cancel.set()
        await asyncio.sleep(0)
        self.assertFalse(running.done())
        self.extractor.release.set()
        result = await running
        self.assertEqual(result['status'], 'cancelled')
        self.assertEqual(result['skipped'], 1)
        self.assertEqual(self.embeddings.last_sync, old)
        self.assertIn(1, self.embeddings.hashes)
        self.assertNotIn(2, self.embeddings.hashes)
        self.extractor.started = None
        retry = await pipeline.sync_documents()
        self.assertEqual(retry['processed'], 1)
        self.assertIn(2, self.embeddings.hashes)

    async def test_cancelled_task_keeps_admission_until_writers_finish(self):
        from app import main
        main._tasks.clear()
        main._cancel_events.clear()
        self.extractor.started, self.extractor.release = asyncio.Event(), asyncio.Event()
        with patch.object(main, 'invalidate_on_sync', lambda: None):
            task_id = await main._run_sync_task()
            await self.extractor.started.wait()
            self.assertEqual((await main.cancel_task(task_id))['status'], 'cancelling')
            for start in (main._run_sync_task, main.reindex):
                with self.assertRaises(main.HTTPException) as error:
                    await start()
                self.assertEqual(error.exception.status_code, 409)
            with self.assertRaises(main.HTTPException):
                await main._run_reindex_documents_task([1], task_type='test', message='test')
            self.assertEqual(main._tasks[task_id]['status'], 'cancelling')
            self.extractor.release.set()
            await asyncio.wait_for(asyncio.gather(*tuple(main._background_workers)), timeout=5)
            self.assertEqual(main._tasks[task_id]['status'], 'cancelled')
            with self.assertRaises(main.HTTPException):
                await main.cancel_task(task_id)

    async def test_partial_repair_does_not_advance_corpus_checkpoint(self):
        from app import main
        main._tasks.clear()
        main._cancel_events.clear()
        previous = self.embeddings.last_sync
        with patch.object(main, 'invalidate_on_sync', lambda: None), patch.object(main, 'embeddings_store', self.embeddings):
            task_id, _ = await main._run_reindex_documents_task([1], task_type='test', message='test')
            await asyncio.wait_for(asyncio.gather(*tuple(main._background_workers)), timeout=5)
            self.assertEqual(main._tasks[task_id]['status'], 'completed')
            self.assertEqual(self.embeddings.last_sync, previous)

    async def test_background_sync_and_reindex_report_errors_as_failed(self):
        from app import main
        self.extractor.fail = True
        with patch.object(main, 'invalidate_on_sync', lambda: None):
            for start in (main._run_sync_task, main.reindex):
                main._tasks.clear()
                main._cancel_events.clear()
                started = await start()
                task_id = started if isinstance(started, str) else started.task_id
                await asyncio.wait_for(asyncio.gather(*tuple(main._background_workers)), timeout=5)
                self.assertEqual(main._tasks[task_id]['status'], 'failed')
                self.assertEqual(main._tasks[task_id]['result']['errors'], 1)


if __name__ == '__main__':
    unittest.main()
