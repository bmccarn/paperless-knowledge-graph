"""Paged archive relationships beside the compact Overview summary, using synthetic graph data only."""
import json
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from neo4j.exceptions import ServiceUnavailable

from tests.runtime import configure_test_environment
configure_test_environment()
from app import main
from app.graph import GraphStore


def row(source, kind, target, **props):
    return dict(source=source, target=target, type=kind, props=props,
                source_label='Organization', source_name=source.upper(), target_label='Organization', target_name=target.upper())


def records(*docs, inferred=False):
    return [json.dumps({'source_doc': doc, 'inferred': inferred, 'evidence_spans': [{'quote': f'Quote {doc}'}]}) for doc in docs]


def rows(result):
    mock = MagicMock()
    mock.__aiter__.return_value = result
    return mock


# A to B twice with different types, B to A once and the owner to A: four relationships.
# EMPLOYED_BY has three source documents and a second stored edge of the same type, which is the same relationship.
ARCHIVE = [
    row('a', 'EMPLOYED_BY', 'b', support_records=records(1, 2)),
    row('a', 'EMPLOYED_BY', 'b', support_records=records(3)),
    row('a', 'PAID_TO', 'b', support_records=records(4, inferred=True)),
    row('b', 'COVERS', 'a', support_records=records(5) + records(6, inferred=True)),
    row('owner', 'RELATED_TO', 'a', source_doc=7),
]
DOCUMENTS = [dict(id=doc, title=f'Document {doc}', date='2024-01-02', doc_type='Letter', parsed_date='2024-01-02') for doc in range(1, 8)]


class RelationshipTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, path, archive=ARCHIVE, owner='owner', overview=None):
        store = GraphStore()
        session = AsyncMock()
        if isinstance(archive, Exception):
            session.run.side_effect = archive
        else:
            session.run.side_effect = lambda query, **params: rows(
                [doc for doc in DOCUMENTS if doc['id'] in params['ids']] if 'MATCH (d:Document)' in query
                else overview.pop(0) if overview else archive)
        store.driver = MagicMock()
        store.driver.session.return_value.__aenter__.return_value = session
        with patch.object(main, 'graph_store', store), \
             patch.object(store, 'get_owner_matches', AsyncMock(return_value=('found', owner, []))), \
             patch.object(main.paperless_client, 'visible_document_ids', AsyncMock(side_effect=lambda ids: set(map(int, ids)))):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test') as client:
                return await client.get(path)

    async def body(self, path, **kwargs):
        response = await self.get(path, **kwargs)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def test_counts_each_type_and_direction_once(self):
        body = await self.body('/graph/relationships')
        self.assertEqual(body['total'], 4)
        self.assertEqual([item['key'] for item in body['relationships']],
                         ['a~EMPLOYED_BY~b', 'a~PAID_TO~b', 'b~COVERS~a', 'owner~RELATED_TO~a'])
        employed = body['relationships'][0]
        self.assertEqual([record['doc_id'] for record in employed['records']], [1, 2, 3])
        self.assertEqual((employed['source'], employed['target'], employed['family']), ('a', 'b', 'parties'))
        self.assertIsNone(body['next'])
        self.assertEqual(body['owner'], 'owner')
        self.assertEqual(body['nodes']['a'], {'label': 'Organization', 'name': 'A'})
        self.assertEqual(body['documents']['4']['title'], 'Document 4')

    async def test_pair_lists_types_directions_and_support(self):
        body = await self.body('/graph/relationships?entity=b&neighbor=a')
        self.assertEqual(body['total'], 3)
        self.assertEqual([(item['source'], item['type'], item['target'], item['support_state'], item['stated_count'], item['inferred_count'])
                          for item in body['relationships']],
                         [('a', 'EMPLOYED_BY', 'b', 'supported', 3, 0), ('a', 'PAID_TO', 'b', 'inferred', 0, 1),
                          ('b', 'COVERS', 'a', 'mixed', 1, 1)])
        self.assertEqual([record['inferred'] for record in body['relationships'][2]['records']], [False, True])
        self.assertEqual((await self.body('/graph/relationships?entity=a'))['total'], 4)

    async def test_owner_shown_by_default_and_hidden_exactly(self):
        shown = await self.body('/graph/relationships')
        hidden = await self.body('/graph/relationships?owner=hide')
        restored = await self.body('/graph/relationships?owner=show')
        keys = lambda body: {item['key'] for item in body['relationships']}
        self.assertEqual(keys(shown) - keys(hidden), {'owner~RELATED_TO~a'})
        self.assertEqual(hidden['total'], 3)
        self.assertEqual(keys(restored), keys(shown))
        self.assertEqual((await self.body('/graph/relationships?owner=hide', owner=None))['total'], 4)

    async def test_filters_apply_per_relationship(self):
        self.assertEqual([item['key'] for item in (await self.body('/graph/relationships?support=inferred'))['relationships']],
                         ['a~PAID_TO~b'])
        self.assertEqual((await self.body('/graph/relationships?support=supported'))['total'], 3)
        self.assertEqual([item['key'] for item in (await self.body('/graph/relationships?min_docs=2'))['relationships']],
                         ['a~EMPLOYED_BY~b', 'b~COVERS~a'])
        self.assertEqual([item['key'] for item in (await self.body('/graph/relationships?families=money'))['relationships']],
                         ['a~PAID_TO~b'])
        # A relationship without document records still counts once under the default filters.
        self.assertEqual((await self.body('/graph/relationships', archive=[row('a', 'RELATED_TO', 'b')]))['total'], 1)

    async def test_two_pages_are_stable_exact_and_disjoint(self):
        first = await self.body('/graph/relationships?limit=2')
        second = await self.body(f"/graph/relationships?limit=2&after={first['next']}")
        reordered = await self.body('/graph/relationships?limit=2', archive=list(reversed(ARCHIVE)))
        self.assertEqual((first['total'], second['total']), (4, 4))
        self.assertEqual(first['relationships'], reordered['relationships'])
        self.assertEqual(first['version'], second['version'])
        keys = [item['key'] for item in first['relationships'] + second['relationships']]
        self.assertEqual(keys, sorted(set(keys)))
        self.assertEqual(len(keys), 4)
        self.assertIsNone(second['next'])
        filtered = await self.body('/graph/relationships?limit=2&owner=hide')
        rest = await self.body(f"/graph/relationships?limit=2&owner=hide&after={filtered['next']}")
        self.assertEqual(filtered['total'], 3)
        self.assertEqual(len(filtered['relationships']) + len(rest['relationships']), 3)
        changed = await self.body('/graph/relationships', archive=ARCHIVE + [row('b', 'PAID_TO', 'a', source_doc=8)])
        self.assertNotEqual(changed['version'], first['version'])
        # Two support edits can swap which relationships match without changing any key or the total.
        swapped = [row('a', 'PAID_TO', 'b', support_records=records(4)) if item['type'] == 'PAID_TO'
                   else row('b', 'COVERS', 'a', support_records=records(5, 6, inferred=True)) if item['type'] == 'COVERS'
                   else item for item in ARCHIVE]
        inferred = await self.body('/graph/relationships?support=inferred', archive=swapped)
        self.assertEqual((inferred['total'], [item['key'] for item in inferred['relationships']]), (1, ['b~COVERS~a']))
        self.assertNotEqual(inferred['version'], first['version'])
        self.assertNotEqual((await self.body('/graph/relationships', owner='a'))['version'], first['version'])

    async def test_parallel_edges_merge_in_a_fixed_order(self):
        store = GraphStore()
        session = AsyncMock()
        session.run.side_effect = lambda query, **params: rows([])
        store.driver = MagicMock()
        store.driver.session.return_value.__aenter__.return_value = session
        with patch.object(store, 'get_owner_matches', AsyncMock(return_value=('found', None, []))):
            await store.get_relationships()
        self.assertIn('ORDER BY elementId(r)', session.run.call_args_list[0].args[0])

    async def test_summary_contract_unchanged_beside_paged_result(self):
        node = lambda key: dict(id=key, label='Organization', name=key.upper(), evidence_doc_count=1, link_count=1,
                                entity_links=1, document_links=0)
        summary = await self.body('/graph/overview', overview=[[node('a'), node('b'), node('owner')], ARCHIVE])
        self.assertEqual(set(summary), {'version', 'columns', 'nodes', 'links', 'link_columns', 'owner', 'unlinked', 'truncated'})
        # The summary merges the three A/B relationships into one pair; the paged result keeps them apart.
        self.assertEqual(len(summary['links']), 2)
        self.assertEqual(summary['owner'], 2)
        paged = await self.body('/graph/relationships')
        self.assertEqual(sum(item['source'] in 'ab' and item['target'] in 'ab' for item in paged['relationships']), 3)

    async def test_bad_parameters_and_access_failure_withhold_results(self):
        for query in ('limit=0', 'limit=5000', 'support=maybe', 'owner=maybe', 'min_docs=0', 'neighbor=a'):
            self.assertEqual((await self.get(f'/graph/relationships?{query}')).status_code, 400 if query == 'neighbor=a' else 422, query)
        failed = await self.get('/graph/relationships', archive=ServiceUnavailable('down'))
        self.assertEqual(failed.status_code, 503)
        self.assertEqual(failed.json(), {'detail': 'graph_unavailable'})



TEST_URI = os.environ.get('NEO4J_TEST_URI', '')
PREFIX = 'relationships-243-'


@unittest.skipUnless(TEST_URI, 'Set NEO4J_TEST_URI to a disposable localhost Bolt URI')
class Neo4jRelationshipTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from urllib.parse import urlparse
        from neo4j import AsyncGraphDatabase
        if urlparse(TEST_URI).hostname not in {'localhost', '127.0.0.1'}:
            raise ValueError('Relationship tests require a disposable localhost database')
        self.store = GraphStore()
        self.store.driver = AsyncGraphDatabase.driver(TEST_URI, auth=None)
        async with self.store.driver.session() as session:
            await (await session.run('''
                CREATE (a:Organization {uuid: $p + 'a', name: 'Synthetic A'}),
                       (b:Organization {uuid: $p + 'b', name: 'Synthetic B'}),
                       (o:Person {uuid: $p + 'owner', name: 'Synthetic relationship owner'}),
                       (d:Document {uuid: $p + 'doc', paperless_id: 952430001, title: 'Synthetic document'}),
                       (a)-[:EMPLOYED_BY {support_records: $two}]->(b),
                       (a)-[:EMPLOYED_BY {source_doc: 3}]->(b),
                       (a)-[:PAID_TO {source_doc: 4, inferred: true}]->(b),
                       (b)-[:COVERS {source_doc_ids: [5]}]->(a),
                       (o)-[:RELATED_TO {source_doc: 7}]->(a),
                       (a)-[:MENTIONS {source_doc: 8}]->(b),
                       (a)-[:RELATED_TO {inferred: true}]->(a),
                       (d)-[:RELATED_TO {source_doc: 9}]->(a)
            ''', p=PREFIX, two=records(1, 2))).consume()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://test')
        self.patches = [patch.object(main, 'graph_store', self.store),
                        patch('app.graph.settings.owner_name', 'Synthetic relationship owner')]
        for item in self.patches:
            item.start()

    async def asyncTearDown(self):
        await self.client.aclose()
        for item in reversed(self.patches):
            item.stop()
        async with self.store.driver.session() as session:
            await (await session.run('MATCH (n) WHERE n.uuid STARTS WITH $p DETACH DELETE n', p=PREFIX)).consume()
        await self.store.close()

    async def keys(self, query=''):
        response = await self.client.get(f'/graph/relationships?entity={PREFIX}a&{query}')
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def test_real_queries_count_page_and_hide_owner(self):
        body = await self.keys()
        self.assertEqual([item['key'].removeprefix(PREFIX) for item in body['relationships']],
                         ['a~EMPLOYED_BY~' + PREFIX + 'b', 'a~PAID_TO~' + PREFIX + 'b', 'b~COVERS~' + PREFIX + 'a',
                          'owner~RELATED_TO~' + PREFIX + 'a'])
        self.assertEqual([record['doc_id'] for record in body['relationships'][0]['records']], [1, 2, 3])
        self.assertEqual(body['owner'], PREFIX + 'owner')
        self.assertEqual(body['nodes'][PREFIX + 'owner'], {'label': 'Person', 'name': 'Synthetic relationship owner'})
        hidden = await self.keys('owner=hide')
        self.assertEqual({item['key'] for item in body['relationships']} - {item['key'] for item in hidden['relationships']},
                         {f'{PREFIX}owner~RELATED_TO~{PREFIX}a'})
        first = await self.keys('limit=2')
        second = await self.keys(f"limit=2&after={first['next']}")
        self.assertEqual(first['relationships'] + second['relationships'], body['relationships'])
        self.assertEqual((first['total'], second['total'], second['next']), (4, 4, None))
        overview = (await self.client.get('/graph/overview')).json()
        self.assertEqual(overview['nodes'][overview['owner']][0], PREFIX + 'owner')


if __name__ == '__main__':
    unittest.main()
