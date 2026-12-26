"""Ask's graph expansion stops at its caps and returns what a full expansion would."""
import json
import os
import unittest
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch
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


# Property values of two copies, in Cypher. Neo4j cannot store null or a nested list as a property.
VALUE_PAIRS = [
    ("true", "1"), ("true", "1.0"), ("false", "0"), ("1", "1.0"), ("0.0", "-0.0"), ("0", "-0.0"), ("0.0/0.0", "0.0/0.0"),
    ("null", "null"), ("null", "1"), ("[]", "null"), ("'1'", "1"), ("[1]", "1"), ("['1']", "[1]"), ("[1, 2]", "[2, 1]"),
    ("[true]", "[1]"), ("[false]", "[0]"), ("[1]", "[1.0]"), ("[0.0]", "[-0.0]"), ("[0]", "[-0.0]"),
    ("[0.0/0.0]", "[0.0/0.0]"), ("[1.5, 0.0/0.0]", "[1.5, 0.0/0.0]"),
    ("date('2026-01-01')", "date('2026-01-01')"), ("date('2026-01-01')", "'2026-01-01'"),
    ("date('2026-01-01')", "localdatetime('2026-01-01T00:00')"),
    ("datetime('2026-01-01T00:00Z')", "datetime('2026-01-01T01:00+01:00')"),
    ("datetime('2026-01-01T00:00Z')", "datetime('2026-01-01T00:00+00:00')"),
    ("datetime('2026-01-01T00:00Z')", "datetime('2026-01-01T00:00[UTC]')"),
    ("datetime('2026-01-01T01:00[Europe/Berlin]')", "datetime('2026-01-01T01:00[Europe/Paris]')"),
    ("datetime('2026-01-01T00:00Z')", "localdatetime('2026-01-01T00:00')"),
    ("[datetime('2026-01-01T00:00Z')]", "[datetime('2026-01-01T01:00+01:00')]"),
    ("time('00:00Z')", "time('01:00+01:00')"), ("duration('P1D')", "duration('PT24H')"),
    ("9007199254740993", "9007199254740992.0"), ("9007199254740992", "9007199254740992.0"),
    ("9223372036854775807", "9223372036854775808.0"), ("[9007199254740993]", "[9007199254740992.0]"),
    ("point({x: 0.0, y: 1})", "point({x: -0.0, y: 1})")]


class FakeDriver:
    """Returns one prepared record."""
    def __init__(self, record):
        self.record = record

    def session(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def run(self, query, **parameters):
        return self

    async def single(self):
        return self.record

    async def __aiter__(self):
        yield self.record


class ProfilingDriver:
    """Runs each query under PROFILE and keeps the number of entities the path procedure expanded."""
    def __init__(self, driver):
        self.driver, self.expanded = driver, 0

    @asynccontextmanager
    async def session(self, **config):
        async with self.driver.session(**config) as session:
            self.active = session
            yield self

    async def run(self, query, **parameters):
        result = await self.active.run('PROFILE ' + query, **parameters)
        self.records = [record async for record in result]
        plans = [(await result.consume()).profile]
        while plans:
            plan = plans.pop()
            plans.extend(plan.get('children', []))
            if plan['operatorType'].startswith('ProcedureCall'):
                self.expanded += plan['args']['Rows']
        return self

    async def single(self):
        return self.records[0] if self.records else None


class SubgraphResultTests(unittest.IsolatedAsyncioTestCase):
    async def test_python_keeps_every_value_neo4j_returned_as_distinct(self):
        values = [True, 1, False, 0, [True], [1], float('nan'), float('nan')]
        record = {'nodes': [{'labels': ['Person'], 'props': {'uuid': 'a', 'value': v}} for v in values],
                  'relationships': [{'type': 'RELATED_TO', 'props': {'inferred': v}} for v in values]}
        store = GraphStore()
        store.driver = FakeDriver(record)
        expected = repr(record)  # a copy: the result may share the record's lists
        self.assertEqual(repr(await store.get_subgraph(['a'], depth=3)), expected)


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
        # Each `dense` seed fills the link cap with two nodes; each `star` seed fills the node cap with 60 links.
        await self.run_query('''
            CREATE (hub:AskExpansion {uuid: 'ax-hub'}), (twin:AskExpansion {uuid: 'ax-twin'}),
                   (pair:AskExpansion {uuid: 'ax-pair'}), (:AskExpansion {uuid: 'ax-alone'}),
                   (loop:AskExpansion {uuid: 'ax-loop'}), (loop)-[:RELATED_TO]->(loop)
            FOREACH (i IN range(1, 20) | CREATE (twin)-[:RELATED_TO {weight: i}]->(:AskExpansion {uuid: 'ax-t' + i}))
            FOREACH (i IN range(1, 300) | CREATE (twin)-[:RELATED_TO {weight: 1}]->(pair))
            FOREACH (i IN range(1, 90) | CREATE (hub)-[:RELATED_TO {weight: i}]->(:AskExpansion {uuid: 'ax-h' + i})
                                                -[:MENTIONS]->(:AskExpansion {paperless_id: 990000000 + i}))
            WITH 1 AS one UNWIND ['', '-2'] AS copy
            CREATE (dense:AskExpansion {uuid: 'ax-dense' + copy}), (other:AskExpansion {uuid: 'ax-other' + copy}),
                   (star:AskExpansion {uuid: 'ax-star' + copy})
            FOREACH (i IN range(1, 120) | CREATE (dense)-[:RELATED_TO {weight: i}]->(other))
            FOREACH (i IN range(1, 60) | CREATE (star)-[:RELATED_TO {weight: i}]->(:AskExpansion {uuid: 'ax-s' + i + copy}))''')

    async def run_query(self, query, **parameters):
        async with self.store.driver.session() as session:
            return await (await session.run(query, **parameters)).data()

    async def test_capped_expansion_equals_the_start_of_a_full_one(self):
        cases = [(['ax-hub'], 3), (['ax-twin'], 3), (['ax-twin', 'ax-hub'], 3), (['ax-pair', 'ax-twin'], 2),
                 (['ax-t1', 'ax-t2', 'ax-h1', 'ax-h2'], 3), (['ax-h1', 'ax-h1', 'ax-unknown', 'ax-alone'], 1),
                 (['ax-loop', 'ax-hub'], 1), (['ax-dense', 'ax-dense-2'], 3),
                 (['ax-star', 'ax-star-2'], 3)]
        for uuids, depth in cases:
            with self.subTest(uuids=uuids, depth=depth):
                full = (await self.run_query(FULL_EXPANSION, uuids=uuids, depth=depth))[0]
                expected = {'nodes': full['nodes'][:50], 'relationships': full['relationships'][:100]}
                self.assertEqual(json.dumps(await self.store.get_subgraph(uuids, depth), sort_keys=True),
                                 json.dumps(expected, sort_keys=True))

    async def test_one_full_cap_does_not_stop_the_other_list(self):
        # Both seeds of a pair have the same shape, so the counts hold whichever one Neo4j expands first.
        for uuids, nodes, links in ((['ax-dense'], 2, 100), (['ax-star'], 50, 60),
                                    (['ax-dense', 'ax-dense-2'], 4, 100), (['ax-star', 'ax-star-2'], 50, 100)):
            with self.subTest(uuids=uuids):
                graph = await self.store.get_subgraph(uuids, 3)
                self.assertEqual((len(graph['nodes']), len(graph['relationships'])), (nodes, links))

    async def test_seeds_without_links_use_the_fallback_result(self):
        fallback = {'nodes': [{'props': {'uuid': 'fallback'}}], 'relationships': [{'type': 'FALLBACK'}]}
        expected = repr(fallback)
        with patch.object(self.store, '_get_subgraph_no_apoc', AsyncMock(return_value=fallback)) as query:
            self.assertEqual(repr(await self.store.get_subgraph(['ax-alone'], 3)), expected)
        query.assert_awaited_once_with(['ax-alone'], 3)

    async def test_seeds_without_links_return_an_empty_graph(self):
        for uuids in (['ax-alone'], ['ax-unknown']):
            self.assertEqual(await self.store.get_subgraph(uuids, 3), {'nodes': [], 'relationships': []})

    async def test_expansion_stops_at_the_seed_that_fills_the_caps(self):
        profiling = ProfilingDriver(self.store.driver)
        store = GraphStore()
        store.driver = profiling
        graph = await store.get_subgraph(['ax-hub'] + [f'ax-h{i}' for i in range(1, 15)], depth=3)
        self.assertEqual((len(graph['nodes']), len(graph['relationships'])), (50, 100))
        self.assertEqual(profiling.expanded, 2)  # the first seed, once for the nodes and once for the links

    async def test_copies_are_merged_exactly_when_neo4j_calls_them_equal(self):
        # `same`: one seed reaches both copies. `apart`: two components share the seed's uuid, so each copy has its own seed.
        shapes = {
            ('link', 'same'): "CREATE (a)-[:R {v: x}]->(b), (a)-[:R {v: y}]->(b)",
            ('link', 'apart'): "CREATE (a)-[:R {v: x}]->(b), (c)-[:R {v: y}]->(d)",
            ('node', 'same'): "SET b.v = x, d.v = y CREATE (a)-[:R {i: 1}]->(b), (a)-[:R {i: 2}]->(d)",
            ('node', 'apart'): "SET b.v = x, d.v = y CREATE (a)-[:R {i: 1}]->(b), (c)-[:R {i: 2}]->(d)"}
        pairs = [pair for first, second in VALUE_PAIRS for pair in ((first, second), (second, first))]
        for (kind, seeds), shape in shapes.items():
            prefix = f'ax-{kind}-{seeds}-'
            await self.run_query(f"""
                WITH [{', '.join(f'[{x}, {y}]' for x, y in pairs)}] AS pairs
                UNWIND range(0, size(pairs) - 1) AS i
                WITH $prefix + i AS seed, pairs[i][0] AS x, pairs[i][1] AS y
                CREATE (a:AskExpansion {{uuid: seed}}), (b:AskExpansion {{uuid: seed + '-end'}}),
                       (c:AskExpansion {{uuid: seed}}), (d:AskExpansion {{uuid: seed + '-end'}})
                WITH a, b, c, d, x, y {shape}""", prefix=prefix)
            for i, (x, y) in enumerate(pairs):
                with self.subTest(kind=kind, seeds=seeds, first=x, second=y):
                    full = (await self.run_query(FULL_EXPANSION, uuids=[f'{prefix}{i}'], depth=3))[0]
                    graph = await self.store.get_subgraph([f'{prefix}{i}'], 3)
                    self.assertEqual(repr(graph['nodes']), repr(full['nodes']))
                    self.assertEqual(repr(graph['relationships']), repr(full['relationships']))
