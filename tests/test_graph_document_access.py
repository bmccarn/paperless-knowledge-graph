"""Graph routes keep the graph's copy of a document's title, date, type and quotes only for documents Paperless lists.

Synthetic data only: document 11 is readable, document 12 is not, and every unreadable field carries MARKER.
"""
import json
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from tests.runtime import configure_test_environment
configure_test_environment()
from app import main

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


if __name__ == '__main__':
    unittest.main()
