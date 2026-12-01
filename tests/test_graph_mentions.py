"""Paged document mentions and mentioned-document source states, using synthetic graph data only."""
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from neo4j.exceptions import ServiceUnavailable

from tests.runtime import configure_test_environment
configure_test_environment()
from app import main
from app.graph import GraphStore
from tests.test_graph_relationships import ARCHIVE, rows


def mention(doc_id, entity, label='Organization'):
    return dict(doc_id=doc_id, entity=entity, label=label, name=entity.upper())


# Document 1 mentions A and C; document 2 mentions A and the owner; document 10 mentions D, which no relationship joins.
MENTIONS = [mention(1, 'a'), mention(1, 'c'), mention(2, 'a'), mention(2, 'owner', 'Person'), mention(10, 'd'),
            mention(1, 'c')]


class MentionTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, path, mentions=MENTIONS, owner='owner', overview=None):
        store = GraphStore()
        session = AsyncMock()
        if isinstance(mentions, Exception):
            session.run.side_effect = mentions
        else:
            session.run.side_effect = lambda query, **params: rows(
                mentions if ':MENTIONS' in query else [] if 'MATCH (d:Document)' in query
                else overview.pop(0) if overview else ARCHIVE)
        store.driver = MagicMock()
        store.driver.session.return_value.__aenter__.return_value = session
        with patch.object(main, 'graph_store', store), \
             patch.object(store, 'get_owner_matches', AsyncMock(return_value=('found', owner, []))):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
                return await client.get(path)

    async def body(self, path, **kwargs):
        response = await self.get(path, **kwargs)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def test_one_mention_per_document_and_entity(self):
        body = await self.body('/graph/mentions')
        self.assertEqual(body['total'], 5)
        self.assertEqual([(item['doc_id'], item['entity']) for item in body['mentions']],
                         [(10, 'd'), (1, 'a'), (1, 'c'), (2, 'a'), (2, 'owner')])
        self.assertEqual(body['mentions'][1], {'key': '1~a', 'doc_id': 1, 'entity': 'a'})
        self.assertEqual(body['nodes']['d'], {'label': 'Organization', 'name': 'D'})
        self.assertIsNone(body['next'])
        self.assertEqual(body['owner'], 'owner')
        # No title, date or type of any document leaves in a page.
        self.assertEqual(set(body), {'version', 'total', 'mentions', 'next', 'owner', 'nodes'})

    async def test_owner_filter_and_pages(self):
        hidden = await self.body('/graph/mentions?owner=hide')
        self.assertEqual([item['key'] for item in hidden['mentions']], ['10~d', '1~a', '1~c', '2~a'])
        self.assertEqual(hidden['total'], 4)
        first = await self.body('/graph/mentions?limit=2')
        second = await self.body(f"/graph/mentions?limit=2&after={first['next']}")
        third = await self.body(f"/graph/mentions?limit=2&after={second['next']}")
        keys = [item['key'] for item in first['mentions'] + second['mentions'] + third['mentions']]
        self.assertEqual(keys, ['10~d', '1~a', '1~c', '2~a', '2~owner'])
        self.assertIsNone(third['next'])
        self.assertEqual({first['version'], second['version'], hidden['version']}, {first['version']})
        changed = await self.body('/graph/mentions', mentions=MENTIONS + [mention(3, 'c')])
        self.assertNotEqual(changed['version'], first['version'])
        self.assertNotEqual((await self.body('/graph/mentions', owner='a'))['version'], first['version'])

    async def test_relationship_total_ignores_mentions(self):
        relationships = await self.body('/graph/relationships')
        self.assertEqual(relationships['total'], 4)
        self.assertNotIn('1~a', {item['key'] for item in relationships['relationships']})

    async def test_overview_summary_unchanged_beside_mentions(self):
        node = lambda key: dict(id=key, label='Organization', name=key.upper(), evidence_doc_count=1, link_count=1,
                                entity_links=1, document_links=1)
        queued = [[node('a'), node('b'), node('owner')], ARCHIVE]
        summary = await self.body('/graph/overview', mentions=MENTIONS, overview=queued)
        self.assertEqual(set(summary), {'version', 'columns', 'nodes', 'links', 'link_columns', 'owner', 'unlinked', 'truncated'})
        self.assertEqual((len(summary['nodes']), len(summary['links'])), (3, 2))
        # Documents stay off the summary: the layer comes only from the mentions route.
        self.assertFalse(any(row[1] == 'Document' for row in summary['nodes']))
        self.assertEqual((await self.body('/graph/mentions'))['total'], 5)

    async def test_bad_parameters_and_access_failure_withhold_results(self):
        for query in ('limit=0', 'limit=5000', 'owner=maybe'):
            self.assertEqual((await self.get(f'/graph/mentions?{query}')).status_code, 422, query)
        failed = await self.get('/graph/mentions', mentions=ServiceUnavailable('down'))
        self.assertEqual((failed.status_code, failed.json()), (503, {'detail': 'graph_unavailable'}))


def paperless_error(status):
    request = httpx.Request('GET', 'http://paperless.invalid/api/documents/1/')
    return httpx.HTTPStatusError('failed', request=request, response=httpx.Response(status, request=request))


class DocumentSourceTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, result):
        fetch = AsyncMock(side_effect=result) if isinstance(result, Exception) else AsyncMock(return_value=result)
        with patch.object(main.paperless_client, 'get_document', fetch):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
                return await client.get('/graph/document-source/7')

    async def test_states_expose_details_only_when_paperless_serves_them(self):
        served = await self.get({'id': 7, 'title': 'Synthetic lease', 'created': '2024-01-02', 'content': 'Secret OCR'})
        self.assertEqual(served.json(), {'doc_id': 7, 'state': 'available', 'title': 'Synthetic lease', 'created': '2024-01-02'})
        for status, state in ((404, 'missing'), (403, 'denied'), (401, 'denied')):
            response = await self.get(paperless_error(status))
            self.assertEqual((response.status_code, response.json()), (200, {'doc_id': 7, 'state': state}), status)
        for failure in (paperless_error(500), httpx.ConnectError('down')):
            response = await self.get(failure)
            self.assertEqual((response.status_code, response.json()), (503, {'detail': 'source_unavailable'}))


TEST_URI = os.environ.get('NEO4J_TEST_URI', '')
PREFIX = 'mentions-245-'


@unittest.skipUnless(TEST_URI, 'Set NEO4J_TEST_URI to a disposable localhost Bolt URI')
class Neo4jMentionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from urllib.parse import urlparse
        from neo4j import AsyncGraphDatabase
        if urlparse(TEST_URI).hostname not in {'localhost', '127.0.0.1'}:
            raise ValueError('Mention tests require a disposable localhost database')
        self.store = GraphStore()
        self.store.driver = AsyncGraphDatabase.driver(TEST_URI, auth=None)
        async with self.store.driver.session() as session:
            await (await session.run('''
                CREATE (a:Organization {uuid: $p + 'a', name: 'Synthetic A'}),
                       (c:Organization {uuid: $p + 'c', name: 'Synthetic C'}),
                       (o:Person {uuid: $p + 'owner', name: 'Synthetic mention owner'}),
                       (d:Document {uuid: $p + 'doc', paperless_id: 952450001, title: 'Synthetic document'}),
                       (e:Document {uuid: $p + 'doc2', paperless_id: 952450002, title: 'Other document'}),
                       (d)-[:MENTIONS {source_doc: 952450001}]->(a),
                       (d)-[:MENTIONS {source_doc: 952450001}]->(c),
                       (d)-[:MENTIONS {source_doc: 952450001}]->(o),
                       (d)-[:ISSUED_BY {source_doc: 952450001}]->(c),
                       (d)-[:MENTIONS]->(e)
            ''', p=PREFIX)).consume()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test')
        self.patches = [patch.object(main, 'graph_store', self.store),
                        patch('app.graph.settings.owner_name', 'Synthetic mention owner')]
        for item in self.patches:
            item.start()

    async def asyncTearDown(self):
        await self.client.aclose()
        for item in reversed(self.patches):
            item.stop()
        async with self.store.driver.session() as session:
            await (await session.run('MATCH (n) WHERE n.uuid STARTS WITH $p DETACH DELETE n', p=PREFIX)).consume()
        await self.store.close()

    async def test_real_query_reads_mentions_only(self):
        mine = lambda body: [item['key'] for item in body['mentions'] if item['entity'].startswith(PREFIX)]
        body = (await self.client.get('/graph/mentions')).json()
        self.assertEqual(mine(body), [f'952450001~{PREFIX}a', f'952450001~{PREFIX}c', f'952450001~{PREFIX}owner'])
        self.assertEqual(body['nodes'][PREFIX + 'c'], {'label': 'Organization', 'name': 'Synthetic C'})
        hidden = (await self.client.get('/graph/mentions?owner=hide')).json()
        self.assertEqual(mine(hidden), [f'952450001~{PREFIX}a', f'952450001~{PREFIX}c'])
        self.assertEqual(hidden['total'], body['total'] - 1)


if __name__ == '__main__':
    unittest.main()
