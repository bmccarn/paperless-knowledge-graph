"""Graph routes keep the graph's copy of a document's title, date, type and quotes only for documents Paperless lists.

Synthetic data only: document 11 is readable, document 12 is not, and every unreadable field carries MARKER.
"""
import asyncio
import json
import os
import time
import unittest
from unittest.mock import AsyncMock, patch
from urllib.parse import urlparse

import httpx
from neo4j import AsyncGraphDatabase

from tests.runtime import configure_test_environment
configure_test_environment()
from app import main
from app.graph import GraphStore

TEST_URI = os.environ.get('NEO4J_TEST_URI', '')

MARKER = 'restricted-marker-245'
BLANK = {'title': None, 'date': None, 'doc_type': None, 'parsed_date': None}
READABLE = {'title': 'Synthetic readable lease', 'date': '2024-01-02', 'doc_type': 'lease', 'parsed_date': '2024-01-02'}
HIDDEN = {'title': f'{MARKER} title', 'date': '2023-05-06', 'doc_type': f'{MARKER} type', 'parsed_date': '2023-05-06'}
RECORDS = [{'doc_id': 11, 'inferred': False, 'confidence': 0.9}, {'doc_id': 12, 'inferred': True, 'confidence': 0.4}]


def documents():
    return {'11': dict(READABLE), '12': dict(HIDDEN)}


def summary():
    return {
        'focus': {'id': 'org-a', 'label': 'Organization', 'name': 'Synthetic A', 'aliases': []},
        'links': [
            {'key': 'org-a~PAYS~org-b', 'type': 'PAYS', 'records': RECORDS,
             'neighbor': {'id': 'org-b', 'label': 'Organization', 'name': 'Synthetic B'}},
            {'key': 'doc-11~MENTIONS~org-a', 'type': 'MENTIONS', 'records': [],
             'neighbor': {'id': 'doc-11', 'label': 'Document', 'name': READABLE['title']}},
            {'key': 'doc-12~MENTIONS~org-a', 'type': 'MENTIONS', 'records': [],
             'neighbor': {'id': 'doc-12', 'label': 'Document', 'name': HIDDEN['title']}},
            # A Document node whose first label is another one.
            {'key': 'doc-12~REFERS_TO~org-a', 'type': 'REFERS_TO', 'records': [],
             'neighbor': {'id': 'doc-12', 'label': 'Letter', 'name': HIDDEN['title']}},
        ],
        'documents': documents(), 'owner_status': 'found', 'owner_match_count': 1, 'owner_duplicates': [],
    }


def relationships():
    return {'version': 'v1', 'total': 9, 'next': 'org-a~PAYS~org-b', 'owner': None,
            'relationships': [{'key': 'org-a~PAYS~org-b', 'source': 'org-a', 'target': 'org-b', 'records': RECORDS}],
            'nodes': {'org-a': {'label': 'Organization', 'name': 'Synthetic A'}}, 'documents': documents()}


def link():
    return {'records': [{**RECORDS[0], 'quotes': ['Synthetic readable quote'], 'rationale': None},
                        {**RECORDS[1], 'quotes': [f'{MARKER} quote'], 'rationale': f'{MARKER} rationale'}]}


def listed(ids):
    """Paperless's answer to the id__in list: only document 11 is listed for the token."""
    return {'count': len(ids), 'next': None, 'previous': None, 'results': [{'id': doc_id} for doc_id in ids]}


class DocumentAccessTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, path, store_method, payload, paperless):
        fetch = AsyncMock(side_effect=paperless) if isinstance(paperless, Exception) else AsyncMock(return_value=paperless)
        with patch.object(main.graph_store, store_method, AsyncMock(return_value=payload)), \
                patch.object(main.paperless_client, '_get', fetch):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
                response = await client.get(path)
        self.assertEqual(response.status_code, 200)
        return response.json(), fetch

    def routes(self):
        return [
            ('/graph/node/org-a?summary=1', 'get_node_summary', summary),
            ('/graph/relationships?entity=org-a', 'get_relationships', relationships),
            ('/graph/subgraph?ids=org-a,org-b', 'get_links_among', lambda: {'links': [], 'documents': documents(),
                                                                             'total': 0, 'truncated': False}),
            ('/graph/link?source=org-a&type=PAYS&target=org-b', 'get_link', link),
        ]

    async def test_routes_drop_unlisted_document_details_and_keep_listed_ones(self):
        for path, method, payload in self.routes():
            with self.subTest(path=path):
                body, fetch = await self.get(path, method, payload(), listed([11]))
                text = json.dumps(body)
                self.assertNotIn(MARKER, text)
                self.assertTrue(READABLE['title'] in text or 'Synthetic readable quote' in text)
                if 'documents' in body:
                    self.assertEqual(body['documents'], {'11': READABLE, '12': BLANK})
                fetch.assert_awaited_once()
                params = fetch.await_args.kwargs['params']
                self.assertEqual((params['id__in'], params['fields']), ('11,12', 'id'))

    async def test_ids_records_and_paging_stay(self):
        body, _ = await self.get('/graph/relationships?entity=org-a', 'get_relationships', relationships(), listed([11]))
        expected = relationships()
        self.assertEqual({key: body[key] for key in ('version', 'total', 'next', 'relationships', 'nodes')},
                         {key: expected[key] for key in ('version', 'total', 'next', 'relationships', 'nodes')})
        self.assertEqual(body['documents'], {'11': READABLE, '12': BLANK})
        body, _ = await self.get('/graph/node/org-a?summary=1', 'get_node_summary', summary(), listed([11]))
        self.assertEqual([link['records'] for link in body['links']], [RECORDS, [], [], []])
        self.assertEqual([link['neighbor']['name'] for link in body['links']], ['Synthetic B', READABLE['title'], '', ''])
        body, _ = await self.get('/graph/link?source=org-a&type=PAYS&target=org-b', 'get_link', link(), listed([11]))
        self.assertEqual(body['records'][1], {**RECORDS[1], 'quotes': [], 'rationale': None})

    async def test_an_unconfirmed_answer_drops_every_document_detail(self):
        failures = [httpx.ConnectError('down'), httpx.HTTPStatusError('denied', request=httpx.Request('GET', 'http://p'),
                                                                     response=httpx.Response(403)),
                    {'count': 2, 'next': 'http://p/api/documents/?page=2', 'results': [{'id': 11}]}]
        for failure in failures:
            for path, method, payload in self.routes():
                with self.subTest(path=path, failure=repr(failure)[:40]):
                    body, _ = await self.get(path, method, payload(), failure)
                    text = json.dumps(body)
                    self.assertNotIn(MARKER, text)
                    if 'documents' in body:
                        self.assertEqual(body['documents'], {'11': BLANK, '12': BLANK})
                    self.assertNotIn('Synthetic readable quote', text)


    async def test_a_malformed_batch_confirms_none_of_its_ids_and_other_batches_stay(self):
        for malformed in (None, [], {'next': None}, {'next': None, 'results': {'id': 250}},
                          {'next': None, 'results': [{'id': '250'}, {'id': True}, 250]}):
            with self.subTest(malformed=malformed):
                answers = {'1': listed([1]), '201': malformed}
                fetch = AsyncMock(side_effect=lambda path, params: answers[params['id__in'].split(',')[0]])
                with patch.object(main.paperless_client, '_get', fetch):
                    self.assertEqual(await main.paperless_client.visible_document_ids(range(1, 401)), {1})
                self.assertEqual(fetch.await_count, 2)


# Raw graph shapes: the node, neighbors, initial and search routes send stored properties as they are.
def record(doc_id, text, **extra):
    return json.dumps({'source_doc': doc_id, 'inferred': False, 'confidence': 0.9, 'evidence_spans': [text],
                       'rationale': text, **extra}, sort_keys=True)


def raw_nodes():
    return [
        {'labels': ['Organization'], 'props': {'uuid': 'org-a', 'name': 'Synthetic A', 'source_doc_ids': [11, 12]}},
        {'labels': ['Organization'], 'props': {'uuid': 'org-b', 'name': 'Synthetic B', 'source_doc_ids': [11, 12]}},
        {'labels': ['Document'], 'props': {'paperless_id': 11, **READABLE, 'extraction_metadata': 'Synthetic readable metadata'}},
        {'labels': ['Document'], 'props': {'paperless_id': 12, **HIDDEN, 'content_hash': f'{MARKER} hash',
                                           'extraction_metadata': f'{MARKER} metadata'}},
    ]


def pays():
    return {'source_doc_ids': [11, 12], 'weight': 2, 'inferred': True, 'implied': True, 'confidence': 0.4,
            'status': f'{MARKER} status',
            'support_records': [record(11, 'Synthetic readable quote'), record(12, f'{MARKER} quote', rating=f'{MARKER} rating')]}


def raw_links():
    return [
        {'id': 'r1', 'type': 'PAYS', 'props': pays(), 'start': 'org-a', 'end': 'org-b'},
        {'id': 'r2', 'type': 'MENTIONS', 'start': 'doc-11', 'end': 'org-a',
         'props': {'source_doc': 11, 'confidence': 0.8, 'evidence_json': '["Synthetic readable mention"]'}},
        {'id': 'r3', 'type': 'MENTIONS', 'start': 'doc-12', 'end': 'org-a',
         'props': {'source_doc': 12, 'confidence': 0.8, 'evidence_json': f'["{MARKER} mention"]',
                   'type_assessment_json': f'{MARKER} assessment'}},
        # An older Document edge that names no source keeps its text only if Paperless lists the Document.
        {'id': 'r4', 'type': 'ISSUED_BY', 'start': 'doc-12', 'end': 'org-b', 'props': {'role': f'{MARKER} role'}},
    ]


def raw_graph():
    return {'nodes': raw_nodes(), 'relationships': raw_links()}


def raw_node(focus):
    """GET /graph/node/{id} without summary: the focus, then each stored link with its neighbor."""
    nodes = {('doc-' + str(n['props']['paperless_id']) if 'paperless_id' in n['props'] else n['props']['uuid']): n
             for n in raw_nodes()}
    links = [{'rel_type': link['type'], 'direction': 'out' if link['start'] == focus else 'in', 'rel_props': link['props'],
              'neighbor_labels': nodes[link['end'] if link['start'] == focus else link['start']]['labels'],
              'neighbor_props': nodes[link['end'] if link['start'] == focus else link['start']]['props']}
             for link in raw_links() if focus in (link['start'], link['end'])]
    return {'labels': nodes[focus]['labels'], 'properties': nodes[focus]['props'], 'relationships': links}


def search_page():
    return {'results': [{'labels': n['labels'], 'properties': n['props'], 'evidence_doc_count': 1,
                         'matched_alias': f'{MARKER} alias' if n['props'].get('paperless_id') == 12 else None}
                        for n in raw_nodes()],
            'total': 9, 'offset': 0, 'limit': 4, 'has_more': True, 'doc_types': {'lease': 1, f'{MARKER} type': 1, 'unknown': 7}}


STALLED = object()


class RawGraphAccessTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, path, store_method, payload, paperless):
        async def answer(path, params):
            if paperless is STALLED:
                await asyncio.Event().wait()
            if isinstance(paperless, Exception):
                raise paperless
            return paperless
        fetch = AsyncMock(side_effect=answer)
        with patch.object(main.graph_store, store_method, AsyncMock(return_value=payload)), \
                patch.object(main.graph_store, 'get_owner_matches', AsyncMock(return_value=('found', None, []))), \
                patch.object(main.paperless_client, '_get', fetch), \
                patch.object(main.paperless_client, 'VISIBILITY_SECONDS', 0.05):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
                response = await client.get(path)
        self.assertEqual(response.status_code, 200)
        return response.json(), fetch

    def routes(self):
        return [
            ('/graph/node/org-a', 'get_node', lambda: raw_node('org-a')),
            ('/graph/node/doc-12', 'get_node', lambda: raw_node('doc-12')),
            ('/graph/neighbors/org-a', 'get_neighbors', raw_graph),
            ('/graph/search?q=synthetic', 'search_nodes', search_page),
        ]

    async def test_the_retired_sample_graph_route_is_gone(self):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
            response = await client.get('/graph/initial')
        self.assertEqual(response.status_code, 404)

    async def test_unlisted_documents_keep_their_ids_and_listed_ones_keep_everything(self):
        for path, method, payload in self.routes():
            with self.subTest(path=path):
                body, fetch = await self.get(path, method, payload(), listed([11]))
                text = json.dumps(body)
                self.assertNotIn(MARKER, text)
                if path != '/graph/node/doc-12':
                    self.assertIn(READABLE['title'], text)
                fetch.assert_awaited_once()
                self.assertEqual(fetch.await_args.kwargs['params']['fields'], 'id')

    async def test_graph_structure_counts_and_readable_evidence_stay(self):
        body, _ = await self.get('/graph/neighbors/org-a', 'get_neighbors', raw_graph(), listed([11]))
        expected = raw_graph()
        self.assertEqual([(n['labels'], n['props']) for n in body['nodes'][:3]], [(n['labels'], n['props']) for n in expected['nodes'][:3]])
        self.assertEqual(body['nodes'][3], {'labels': ['Document'], 'props': {'paperless_id': 12}})
        self.assertEqual([(r['id'], r['type'], r['start'], r['end']) for r in body['relationships']],
                         [(r['id'], r['type'], r['start'], r['end']) for r in expected['relationships']])
        self.assertEqual(body['relationships'][1], expected['relationships'][1])
        paid = body['relationships'][0]['props']
        self.assertEqual({key: paid[key] for key in ('source_doc_ids', 'weight', 'inferred', 'implied', 'confidence')},
                         {'source_doc_ids': [11, 12], 'weight': 2, 'inferred': True, 'implied': True, 'confidence': 0.4})
        self.assertNotIn('status', paid)
        self.assertEqual([json.loads(raw) for raw in paid['support_records']],
                         [json.loads(record(11, 'Synthetic readable quote')),
                          {'source_doc': 12, 'inferred': False, 'confidence': 0.9}])
        self.assertEqual(body['relationships'][2]['props'], {'source_doc': 12, 'confidence': 0.8})
        self.assertEqual(body['relationships'][3]['props'], {})

        body, _ = await self.get('/graph/node/doc-12', 'get_node', raw_node('doc-12'), listed([11]))
        self.assertEqual(body['properties'], {'paperless_id': 12})
        self.assertEqual([link['neighbor_props']['name'] for link in body['relationships']], ['Synthetic A', 'Synthetic B'])

        body, _ = await self.get('/graph/search?q=synthetic', 'search_nodes', search_page(), listed([11]))
        self.assertEqual({key: body[key] for key in ('total', 'offset', 'limit', 'has_more')},
                         {'total': 9, 'offset': 0, 'limit': 4, 'has_more': True})
        self.assertEqual([row['properties'] for row in body['results']][2:],
                         [raw_nodes()[2]['props'], {'paperless_id': 12}])
        self.assertIsNone(body['results'][3]['matched_alias'])
        self.assertEqual(body['doc_types'], {})

    async def test_entity_rows_make_no_paperless_request_and_only_an_excluding_search_keeps_its_facet(self):
        page = search_page()
        page['results'] = page['results'][:2]
        # The facet names a document type from a matching Document on another page.
        for query, facet in (('exclude_documents=1', page['doc_types']), ('type=Organization', {}), ('', {})):
            with self.subTest(query=query):
                body, fetch = await self.get(f'/graph/search?q=synthetic&{query}', 'search_nodes', json.loads(json.dumps(page)), listed([]))
                fetch.assert_not_awaited()
                self.assertEqual(body['doc_types'], facet)
                self.assertEqual([row['properties'] for row in body['results']], [row['properties'] for row in page['results']])
                self.assertNotIn(MARKER, json.dumps(body) if facet == {} else '')

    async def test_a_typed_search_protects_documents_with_other_labels_and_ids_only(self):
        page = search_page()
        page['results'] = [
            {'labels': ['Organization', 'Document'], 'properties': {'paperless_id': 12, 'uuid': 'doc-org', 'name': f'{MARKER} name',
                                                                    'title': f'{MARKER} title', 'aliases': [f'{MARKER} alias']},
             'evidence_doc_count': 1, 'matched_alias': f'{MARKER} alias'},
            {'labels': ['Organization'], 'properties': {'paperless_id': 12, 'name': f'{MARKER} name'},
             'evidence_doc_count': 1, 'matched_alias': None},
            {'labels': ['Organization', 'Document'], 'properties': {'paperless_id': 11, 'uuid': 'doc-listed', **READABLE},
             'evidence_doc_count': 1, 'matched_alias': None},
            {'labels': ['Organization'], 'properties': {'uuid': 'org-a', 'name': 'Synthetic A'}, 'evidence_doc_count': 2, 'matched_alias': None},
        ]
        body, fetch = await self.get('/graph/search?q=synthetic&type=Organization', 'search_nodes', page, listed([11]))
        fetch.assert_awaited_once()
        self.assertEqual(fetch.await_args.kwargs['params']['id__in'], '11,12')
        self.assertNotIn(MARKER, json.dumps(body))
        self.assertEqual([row['properties'] for row in body['results']],
                         [{'paperless_id': 12, 'uuid': 'doc-org'}, {'paperless_id': 12},
                          {'paperless_id': 11, 'uuid': 'doc-listed', **READABLE}, {'uuid': 'org-a', 'name': 'Synthetic A'}])
        self.assertEqual([row['matched_alias'] for row in body['results']], [None, None, None, None])
        self.assertEqual((body['total'], body['has_more'], body['doc_types']), (9, True, {}))

    async def test_an_unavailable_malformed_or_stalled_answer_sends_no_document_details(self):
        for failure in (httpx.ConnectError('down'), httpx.ReadTimeout('slow'), None,
                        {'count': 2, 'next': 'http://p/api/documents/?page=2', 'results': [{'id': 11}]}, STALLED):
            for path, method, payload in self.routes():
                with self.subTest(path=path, failure=repr(failure)[:40]):
                    started = time.monotonic()
                    body, _ = await self.get(path, method, payload(), failure)
                    self.assertLess(time.monotonic() - started, 2)
                    text = json.dumps(body)
                    self.assertNotIn(MARKER, text)
                    self.assertNotIn(READABLE['title'], text)
                    self.assertNotIn('Synthetic readable quote', text)


class VisibilityDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_stalled_batch_is_cancelled_at_the_deadline_and_finished_batches_count(self):
        cancelled = []

        async def answer(path, params):
            if params['id__in'].startswith('201'):
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled.append(params['id__in'][:3])
                    raise
            return listed([1])

        with patch.object(main.paperless_client, '_get', AsyncMock(side_effect=answer)), \
                patch.object(main.paperless_client, 'VISIBILITY_SECONDS', 0.05):
            started = time.monotonic()
            # Without the deadline the stalled batch never ends; wait_for turns that into a failure, not a hang.
            found = await asyncio.wait_for(main.paperless_client.visible_document_ids(range(1, 401)), 2)
            elapsed = time.monotonic() - started
        self.assertEqual(found, {1})
        self.assertEqual(cancelled, ['201'])
        self.assertLess(elapsed, 1)

    def test_the_lookup_deadline_is_five_seconds(self):
        self.assertEqual(main.paperless_client.VISIBILITY_SECONDS, 5.0)


@unittest.skipUnless(TEST_URI, 'Set NEO4J_TEST_URI to a disposable localhost Bolt URI')
class Neo4jSearchAccessTests(unittest.IsolatedAsyncioTestCase):
    """Real search queries over a Document with a second label and a node that has only a Paperless id."""

    async def asyncSetUp(self):
        if urlparse(TEST_URI).hostname not in {'localhost', '127.0.0.1'}:
            raise ValueError('Search access tests require a disposable localhost database')
        self.store = GraphStore()
        self.store.driver = AsyncGraphDatabase.driver(TEST_URI, auth=None)
        async with self.store.driver.session() as session:
            await (await session.run('''
                CREATE (:Organization:Document {paperless_id: 961012, uuid: 'searchaudit-doc', name: 'Searchaudit labelled',
                                                title: $marker, doc_type: $marker}),
                       (:SearchAuditOrg {paperless_id: 961013, name: 'Searchaudit id only', title: $marker, doc_type: $marker}),
                       (:Organization {uuid: 'searchaudit-org', name: 'Searchaudit entity'})
            ''', marker=f'{MARKER} stored')).consume()
        self.lookup = AsyncMock(return_value=set())
        for item in (patch.object(main, 'graph_store', self.store),
                     patch.object(main.paperless_client, 'visible_document_ids', self.lookup)):
            item.start()
            self.addCleanup(item.stop)

    async def asyncTearDown(self):
        async with self.store.driver.session() as session:
            await (await session.run("MATCH (n) WHERE n.uuid STARTS WITH 'searchaudit-' OR n.paperless_id IN [961012, 961013] "
                                     "DETACH DELETE n")).consume()
        await self.store.close()

    async def search(self, **params):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
            response = await client.get('/graph/search', params={'q': 'searchaudit', **params})
        self.assertEqual(response.status_code, 200)
        return response.json()

    async def test_a_typed_search_protects_a_document_with_another_label(self):
        body = await self.search(type='Organization')
        self.assertNotIn(MARKER, json.dumps(body))
        self.assertEqual(sorted(json.dumps(row['properties'], sort_keys=True) for row in body['results']),
                         sorted([json.dumps({'paperless_id': 961012, 'uuid': 'searchaudit-doc'}, sort_keys=True),
                                 json.dumps({'name': 'Searchaudit entity', 'uuid': 'searchaudit-org'}, sort_keys=True)]))
        self.assertEqual((body['total'], body['doc_types']), (2, {}))
        self.lookup.assert_awaited_once()

    async def test_excluding_documents_leaves_out_every_document_shape_and_keeps_the_facet(self):
        body = await self.search(exclude_documents=1)
        self.assertEqual([row['properties']['uuid'] for row in body['results']], ['searchaudit-org'])
        self.assertEqual((body['total'], body['doc_types']), (1, {'unknown': 1}))
        self.assertNotIn(MARKER, json.dumps(body))
        self.lookup.assert_not_awaited()


if __name__ == '__main__':
    unittest.main()
