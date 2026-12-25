"""Ask's graph expansion stops at its caps and returns what a full expansion would."""
import json
import os
import unittest
from urllib.parse import urlparse

from neo4j import AsyncGraphDatabase

from tests.runtime import configure_test_environment
configure_test_environment()
from app.graph import GraphStore

TEST_URI = os.environ.get('NEO4J_TEST_URI', '')
# Expands every seed completely before the caps apply: the reference for nodes, links and their order.
FULL_EXPANSION = '''
    MATCH (n) WHERE n.uuid IN $uuids
    CALL apoc.path.subgraphAll(n, {maxLevel: $depth}) YIELD nodes, relationships
    WITH collect(nodes) AS node_lists, collect(relationships) AS link_lists
    WITH reduce(acc = [], x IN node_lists | acc + x) AS all_nodes, reduce(acc = [], x IN link_lists | acc + x) AS all_links
    UNWIND all_nodes AS n
    WITH collect(DISTINCT {labels: labels(n), props: properties(n)}) AS nodes, all_links
    UNWIND all_links AS r
    RETURN nodes, collect(DISTINCT {type: type(r), props: properties(r),
        start_uuid: coalesce(startNode(r).uuid, toString(startNode(r).paperless_id)),
        end_uuid: coalesce(endNode(r).uuid, toString(endNode(r).paperless_id)), weight: r.weight}) AS relationships'''


class FakeDriver:
    """Serves one record per seed and counts how many the caller takes."""
    def __init__(self, records):
        self.records, self.taken, self.fetch_size = records, 0, None

    def session(self, fetch_size=None):
        self.fetch_size = fetch_size
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def run(self, query, **parameters):
        return self

    async def __aiter__(self):
        for record in self.records:
            self.taken += 1
            yield record


class SubgraphStopTests(unittest.IsolatedAsyncioTestCase):
    async def test_expansion_stops_once_both_caps_are_reached(self):
        # The second seed repeats ten nodes and links, so only the third one fills both caps.
        records = [{'nodes': [{'props': {'uuid': i}} for i in range(at, at + 50)],
                    'relationships': [{'props': {'weight': i}} for i in range(at, at + 50)]}
                   for at in (0, 40, 90, 140, 190)]
        store = GraphStore()
        store.driver = FakeDriver(records)
        graph = await store.get_subgraph(['seed'] * 5, depth=3)
        self.assertEqual([n['props']['uuid'] for n in graph['nodes']], list(range(50)))
        self.assertEqual([r['props']['weight'] for r in graph['relationships']], list(range(100)))
        self.assertEqual((store.driver.taken, store.driver.fetch_size), (3, 1))


@unittest.skipUnless(TEST_URI, 'Set NEO4J_TEST_URI to a disposable localhost Bolt URI')
class Neo4jSubgraphExpansionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        if urlparse(TEST_URI).hostname not in {'localhost', '127.0.0.1'}:
            raise ValueError('Subgraph tests require a disposable localhost database')
        self.store = GraphStore()
        self.store.driver = AsyncGraphDatabase.driver(TEST_URI, auth=None)
        self.addAsyncCleanup(self.store.driver.close)
        await self.run_query("MATCH (n:AskExpansion) DETACH DELETE n")
        self.addAsyncCleanup(self.run_query, "MATCH (n:AskExpansion) DETACH DELETE n")
        # `twin` has 300 identical parallel links in front of others; `hub` alone exceeds both caps.
        await self.run_query('''
            CREATE (hub:AskExpansion {uuid: 'ax-hub'}), (twin:AskExpansion {uuid: 'ax-twin'}),
                   (pair:AskExpansion {uuid: 'ax-pair'}), (:AskExpansion {uuid: 'ax-alone'}),
                   (loop:AskExpansion {uuid: 'ax-loop'}), (loop)-[:RELATED_TO]->(loop)
            FOREACH (i IN range(1, 20) | CREATE (twin)-[:RELATED_TO {weight: i}]->(:AskExpansion {uuid: 'ax-t' + i}))
            FOREACH (i IN range(1, 300) | CREATE (twin)-[:RELATED_TO {weight: 1}]->(pair))
            FOREACH (i IN range(1, 90) | CREATE (hub)-[:RELATED_TO {weight: i}]->(:AskExpansion {uuid: 'ax-h' + i})
                                                -[:MENTIONS]->(:AskExpansion {paperless_id: 990000000 + i}))''')

    async def run_query(self, query, **parameters):
        async with self.store.driver.session() as session:
            return await (await session.run(query, **parameters)).data()

    async def test_capped_expansion_equals_the_start_of_a_full_one(self):
        cases = [(['ax-hub'], 3), (['ax-twin'], 3), (['ax-twin', 'ax-hub'], 3), (['ax-pair', 'ax-twin'], 2),
                 (['ax-t1', 'ax-t2', 'ax-h1', 'ax-h2'], 3), (['ax-h1', 'ax-h1', 'ax-unknown', 'ax-alone'], 1),
                 (['ax-loop', 'ax-hub'], 1)]
        for uuids, depth in cases:
            with self.subTest(uuids=uuids, depth=depth):
                full = (await self.run_query(FULL_EXPANSION, uuids=uuids, depth=depth))[0]
                expected = {'nodes': full['nodes'][:50], 'relationships': full['relationships'][:100]}
                self.assertEqual(json.dumps(await self.store.get_subgraph(uuids, depth), sort_keys=True),
                                 json.dumps(expected, sort_keys=True))

    async def test_seeds_without_links_return_an_empty_graph(self):
        for uuids in (['ax-alone'], ['ax-unknown']):
            self.assertEqual(await self.store.get_subgraph(uuids, 3), {'nodes': [], 'relationships': []})
