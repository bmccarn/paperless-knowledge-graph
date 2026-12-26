"""Node lookups by uuid or document id: no whole-graph scan for a match, and no node lost to a missing label."""
import ast
import asyncio
import json
import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from urllib.parse import urlparse

from tests.runtime import configure_test_environment
configure_test_environment()
import neo4j
from neo4j import AsyncGraphDatabase

from app import extraction_evidence, pipeline
from app.entity_policy import ENTITY_TYPES
from app.graph import GraphStore, UUID_LABELS, _document_ids
from app.record_names import RECORD_LABELS

TEST_URI = os.environ.get('NEO4J_TEST_URI', '')
P = 'graph-lookup-test-'
DOC = 953000001
FILLER = 1000  # linked pairs of a Person and an Organization; a statement with fewer hits scanned nothing


class LabelCoverageTests(unittest.TestCase):
    def test_every_writable_label_has_a_uuid_constraint(self):
        written = {*ENTITY_TYPES, *extraction_evidence.ENTITY_TYPES, *pipeline.VALID_ENTITY_TYPES,
                   *pipeline._CANONICAL_ENTITY_TYPE.values(), *RECORD_LABELS}
        # Labels given as text to the two functions that create a node with a uuid.
        for path in (Path(__file__).resolve().parents[1] / 'app').glob('*.py'):
            for call in ast.walk(ast.parse(path.read_text())):
                if isinstance(call, ast.Call) and getattr(call.func, 'attr', getattr(call.func, 'id', '')) in {'create_node', '_attach'}:
                    written.update(arg.value for arg in call.args[:2] if isinstance(arg, ast.Constant))
        # The resolver stores an extracted Document as a DocumentRef; a Document node has a paperless_id instead.
        self.assertEqual(written - {'Document'}, set(UUID_LABELS))

    def test_only_exact_document_ids_are_parsed(self):
        self.assertEqual(_document_ids(['doc-12', 'doc-012', 'doc-1_0', 'doc- 7', 'doc-x', '12', f'doc-{2 ** 63}', 'a']), [12])


def db_hits(plan):
    return plan.get('dbHits', 0) + sum(db_hits(child) for child in plan.get('children', []))


@unittest.skipUnless(TEST_URI, 'Set NEO4J_TEST_URI to a disposable localhost Bolt URI')
class Neo4jLookupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        if urlparse(TEST_URI).hostname not in {'localhost', '127.0.0.1'}:
            raise ValueError('Lookup integration tests require a disposable localhost database')
        self.store = GraphStore()
        # The seeks need the constraints that init() creates. Other tests start without them.
        with patch('app.graph.settings.neo4j_uri', TEST_URI):
            async with AsyncGraphDatabase.driver(TEST_URI, auth=None) as driver:
                before = {row['name'] for row in (await driver.execute_query('SHOW CONSTRAINTS')).records}
                indexes = {row['name'] for row in (await driver.execute_query('SHOW INDEXES')).records}
            await self.store.init()
        self.store.review_store = AsyncMock()
        self.addAsyncCleanup(self.store.close)
        self.addAsyncCleanup(self.drop_new, before, indexes)
        await self.clean()
        self.addAsyncCleanup(self.clean)
        await self.query('''
            CREATE (a:Person {uuid: $p + 'a', name: 'Lookup A'}), (b:Organization {uuid: $p + 'b', name: 'Lookup B'}),
                   (d:Document {paperless_id: $doc, title: 'Lookup document'}),
                   (old:Document {uuid: $p + 'old', name: 'Legacy document reference'}),
                   (:Person:Organization {uuid: $p + 'two', name: 'Two labels'}),
                   (a)-[:WORKS_FOR {source_doc: $doc}]->(b), (d)-[:MENTIONS {source_doc: $doc}]->(a),
                   (old)-[:RELATED_TO {source_doc: $doc}]->(a),
                   (:Document {uuid: $p + 'both', paperless_id: $doc + 1})-[:SIGNED_BY {source_doc: $doc}]->(b)
            WITH a UNWIND range(1, $filler) AS i
            CREATE (:Person {uuid: $p + 'person-' + toString(i)})-[:WORKS_FOR]->(:Organization {uuid: $p + 'org-' + toString(i)})''', filler=FILLER)

    async def drop_new(self, constraints, indexes):
        for kind, before in (('CONSTRAINT', constraints), ('INDEX', indexes)):
            for row in await self.query(f"SHOW {kind}{'S' if kind == 'CONSTRAINT' else 'ES'}"):
                if row['name'] not in before:
                    await self.query(f"DROP {kind} `{row['name']}`")

    async def query(self, text, **values):
        async with self.store.driver.session() as session:
            return await (await session.run(text, p=P, doc=DOC, **values)).data()

    async def clean(self):
        await self.query('MATCH (n) WHERE n.uuid STARTS WITH $p OR n.paperless_id = $doc DETACH DELETE n')

    async def scans(self, call):
        """Whether each statement that `call` sends reads as many records as a scan, profiled in a transaction that is rolled back."""
        sent = []

        def recording(run):
            async def record(self, query, parameters=None, **values):
                sent.append((getattr(query, 'text', query), {**(parameters or {}), **values}))
                return await run(self, query, parameters, **values)
            return record

        with patch.object(neo4j.AsyncSession, 'run', recording(neo4j.AsyncSession.run)), \
                patch.object(neo4j.AsyncManagedTransaction, 'run', recording(neo4j.AsyncManagedTransaction.run)):
            await call
        hits = []
        async with self.store.driver.session() as session:
            for text, values in sent:
                async with await session.begin_transaction() as tx:
                    hits.append(db_hits((await (await tx.run('PROFILE ' + text, values)).consume()).profile))
                    await tx.rollback()
        return [hit >= FILLER for hit in hits]

    async def test_a_match_never_scans_the_graph(self):
        a, b, doc, store = P + 'a', P + 'b', f'doc-{DOC}', self.store
        calls = {
            'node': store.get_node(a), 'document': store.get_node(doc), 'numeric': store.get_node(str(DOC)),
            'fields': store.get_node_fields([a, b, doc]), 'name': store.get_entity_name(a),
            'link': store.get_link(a, 'WORKS_FOR', b), 'document link': store.get_link(doc, 'MENTIONS', a),
            'among': store.get_links_among([a, b]), 'neighbors': store.get_neighbors(a, 1),
            'neighbors without APOC': store._get_neighbors_no_apoc(doc, 1),
            'paths': store.find_paths(a, b, max_len=4, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20),
            'no path': store.find_paths(a, P + 'two', max_len=2, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20),
            'documents of an entity': store.search_nodes('', node_type='Document', include_page=True, entity=a),
            'source': store.record_entity_source(a, DOC),
            'alias': store.add_entity_alias_record(a, {'alias': 'Lookup Alias', 'status': 'active'}),
            'anchor': store.protect_review_anchor(a),
            'relationship': store.create_relationship(a, 'Person', b, 'Organization', 'KNOWS', {'source_doc': DOC}),
        }
        for name, call in calls.items():
            with self.subTest(name=name):
                self.assertNotIn(True, await self.scans(call))

    async def test_purge_scans_only_for_support_away_from_the_document(self):
        await self.query("CREATE (:Event {uuid: $p + 'unlinked', source_doc_ids: [$doc]})")
        hits = await self.scans(self.store.delete_document_graph(DOC))
        # One relationship scan for support between two entities, one node scan for support without an edge.
        self.assertEqual(hits.count(True), 2)
        self.assertEqual(await self.query("MATCH (n {uuid: $p + 'unlinked'}) RETURN n"), [])

    async def test_purge_cleans_up_a_label_outside_the_list(self):
        revoked = json.dumps({'alias': 'Old name', 'type': 'Asset', 'status': 'revoked'})
        # Support recorded on the node, support given only by an edge, and a review anchor.
        await self.query('''MATCH (d:Document {paperless_id: $doc})
            CREATE (:Asset {uuid: $p + 'asset', name: 'Asset', source_doc_ids: [$doc], alias_records: [$revoked]}),
                   (d)-[:MENTIONS {source_doc: $doc}]->(:Asset {uuid: $p + 'asset-edge', name: 'Linked asset'}),
                   (:Asset {uuid: $p + 'asset-anchor', source_doc_ids: [$doc], review_anchor: true})''', revoked=revoked)
        await self.store.delete_document_graph(DOC)
        self.assertEqual(await self.query('MATCH (n:Asset) WHERE n.uuid STARTS WITH $p RETURN n.uuid AS uuid, n.source_doc_ids AS docs'),
                         [{'uuid': P + 'asset-anchor', 'docs': []}])
        self.store.review_store.preserve_alias_revocations.assert_awaited_once()
        deleted = self.store.review_store.delete_entity_embeddings.await_args.args[0]
        self.assertLessEqual({P + 'asset', P + 'asset-edge', P + 'asset-anchor'}, set(deleted))

    async def test_a_label_outside_the_list_works_in_every_operation(self):
        # Undo restores the labels in the merge journal, so such a node can exist.
        asset, other, a, store = P + 'asset', P + 'asset-two', P + 'a', self.store
        await self.query('''MATCH (d:Document {paperless_id: $doc}), (a:Person {uuid: $p + 'a'})
            CREATE (d)-[:MENTIONS {source_doc: $doc}]->(x:Asset {uuid: $p + 'asset', name: 'Lookup asset'}),
                   (x)-[:PART_OF {source_doc: $doc}]->(:Asset {uuid: $p + 'asset-two', name: 'Second asset'}),
                   (a)-[:OWNS {source_doc: $doc}]->(x)''')
        self.assertEqual((await store.get_node(asset))['labels'], ['Asset'])
        self.assertEqual(await store.get_entity_name(asset), {'uuid': asset, 'name': 'Lookup asset', 'labels': ['Asset']})
        self.assertEqual(set(await store.get_node_fields([asset, a])), {asset, a})
        self.assertEqual((await store.get_node_summary(asset))['focus']['name'], 'Lookup asset')
        self.assertIsNotNone(await store.get_link(asset, 'PART_OF', other))
        self.assertEqual({link['type'] for link in (await store.get_links_among([asset, other, a]))['links']}, {'PART_OF', 'OWNS'})
        for graph in (await store.get_neighbors(asset, 1), await store._get_neighbors_no_apoc(asset, 1)):
            self.assertEqual({node['props'].get('uuid') for node in graph['nodes']}, {asset, other, a, None})
        page = await store.search_nodes('', node_type='Document', include_page=True, entity=asset)
        self.assertEqual((page['total'], [row['properties']['paperless_id'] for row in page['results']]), (1, [DOC]))
        paths = dict(max_len=2, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20)
        for ends in ((a, other), (other, a), (asset, other)):
            self.assertEqual(len((await store.find_paths(*ends, **paths))['paths']), 1, ends)
        unlinked = await store.find_paths(asset, P + 'two', **paths)
        self.assertEqual((unlinked['paths'], {uid: node['name'] for uid, node in unlinked['nodes'].items()}),
                         ([], {asset: 'Lookup asset', P + 'two': 'Two labels'}))
        await store.record_entity_source(asset, DOC, identity_hint='hint')
        for status in ('active', 'revoked'):
            await store.add_entity_alias_record(asset, {'alias': status, 'type': 'Asset', 'status': status})
        await store.protect_review_anchor(asset)
        await store.create_relationship(asset, 'Asset', a, 'Person', 'KNOWS', {'source_doc': DOC})
        node = await store.get_node(asset)
        self.assertEqual({key: node['properties'][key] for key in ('source_doc_ids', 'identity_hints', 'aliases', 'review_anchor')},
                         {'source_doc_ids': [DOC], 'identity_hints': ['hint'], 'aliases': ['active', 'revoked'], 'review_anchor': True})
        self.assertIn('KNOWS', [link['rel_type'] for link in node['relationships']])

    async def test_paths_ignore_an_entity_that_took_a_deleted_ends_element_id(self):
        """An end is deleted after its lookup, and a stranger linked to the other end takes its element id.

        Neo4j decides when to reuse an id, so the hook hands the stranger's id to the search instead.
        """
        a, b = P + 'a', P + 'b'
        real, state = neo4j.AsyncSession.run, {}

        def swap(value):
            return [state['new'] if item == state['old'] else item for item in value] if isinstance(value, list) else value

        async def run(session, query, parameters=None, **values):
            if 'MATCH p =' in getattr(query, 'text', query):
                if not state:
                    row, = await self.query('''MATCH (a {uuid: $p + 'a'}), (b {uuid: $p + 'b'})
                        CREATE (new:Person {uuid: $p + 'stranger', name: 'Stranger'})-[:WORKS_FOR {source_doc: $doc}]->(b)
                        WITH a, elementId(a) AS old, elementId(new) AS new DETACH DELETE a RETURN old, new''')
                    state.update(row)
                values = {key: swap(value) for key, value in values.items()}
            return await real(session, query, parameters, **values)

        for ends in ((a, b), (b, a)):
            with self.subTest(ends=ends):
                state.clear()
                await self.query("MATCH (n {uuid: $p + 'stranger'}) DETACH DELETE n")
                await self.query('''MERGE (a:Person {uuid: $p + 'a'}) WITH a MATCH (b:Organization {uuid: $p + 'b'})
                                    MERGE (a)-[:WORKS_FOR]->(b)''')
                # The original query() goes through the hook too, but only the path statement triggers it.
                with patch.object(neo4j.AsyncSession, 'run', run):
                    result = await self.store.find_paths(*ends, max_len=2, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20)
                self.assertTrue(state, 'the hook did not run')
                self.assertEqual(result['paths'], [])
                self.assertNotIn(P + 'stranger', result['nodes'])

    async def test_entity_operations_still_refuse_a_document(self):
        old, a = P + 'old', P + 'a'
        self.assertIsNone(await self.store.get_entity_name(old))
        self.assertEqual((await self.store.get_links_among([old, a]))['links'], [])
        self.assertEqual((await self.store.search_nodes('', node_type='Document', include_page=True, entity=old))['total'], 0)
        result = await self.store.find_paths(old, a, max_len=2, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20)
        self.assertEqual((result['paths'], set(result['nodes'])), ([], {a}))
        with self.assertRaises(ValueError):
            await self.store.record_entity_source(old, DOC)
        with self.assertRaises(ValueError):
            await self.store.add_entity_alias_record(old, {'alias': 'x', 'status': 'active'})

    async def test_concurrent_sources_on_one_entity_are_all_kept(self):
        await asyncio.gather(*(self.store.record_entity_source(P + 'a', i) for i in range(1, 41)))
        self.assertEqual(sorted((await self.store.get_node(P + 'a'))['properties']['source_doc_ids']), list(range(1, 41)))

    async def test_a_uuid_under_two_labels_does_not_hide_a_legacy_node(self):
        await self.query("CREATE (:Person {uuid: $p + 'same'}), (:Organization {uuid: $p + 'same'})")
        self.assertEqual(set(await self.store.get_node_fields([P + 'same', P + 'old'])), {P + 'same', P + 'old'})

    async def test_a_missing_id_still_scans_for_a_legacy_node(self):
        self.assertEqual(await self.scans(self.store.get_node(P + 'none')), [True])

    async def test_a_legacy_document_with_a_uuid_is_still_found(self):
        old, a = P + 'old', P + 'a'
        self.assertEqual((await self.store.get_node(old))['properties']['uuid'], old)
        self.assertEqual(set(await self.store.get_node_fields([a, old])), {a, old})
        self.assertIsNotNone(await self.store.get_link(old, 'RELATED_TO', a))
        for graph in (await self.store.get_neighbors(old, 1), await self.store._get_neighbors_no_apoc(old, 1)):
            self.assertEqual({node['props']['uuid'] for node in graph['nodes']}, {old, a})
        # A summary needs the fields of every neighbor, keyed by the uuid even when a Document has both ids.
        summary = await self.store.get_node_summary(P + 'b')
        self.assertIn(P + 'both', [link['neighbor']['id'] for link in summary['links']])
        await self.store.protect_review_anchor(old)
        self.assertTrue((await self.store.get_node(old))['properties']['review_anchor'])

    async def test_a_node_with_two_labels_is_found_once(self):
        two = P + 'two'
        with patch('warnings.warn') as warn:  # single() warns about a second row
            self.assertEqual(set((await self.store.get_node(two))['labels']), {'Person', 'Organization'})
        warn.assert_not_called()
        self.assertEqual(set(await self.store.get_node_fields([two])), {two})

    async def test_missing_and_inexact_ids_find_nothing(self):
        for missing in (P + 'none', 'doc-953999999', 'none', ''):
            with self.subTest(missing=missing):
                self.assertIsNone(await self.store.get_node(missing))
                self.assertEqual((await self.store.get_neighbors(missing, 1))['nodes'], [])
        for source in (str(DOC), f'doc-0{DOC}', f'doc-{2 ** 70}'):
            with self.subTest(source=source):
                self.assertIsNone(await self.store.get_link(source, 'MENTIONS', P + 'a'))
                self.assertEqual(await self.store.get_node_fields([source]), {})
        with self.assertRaises(ValueError):
            await self.store.record_entity_source(P + 'none', DOC)

    async def test_relationship_endpoints_are_document_ids_or_entity_uuids(self):
        a, b, create = P + 'a', P + 'b', self.store.create_relationship
        for document in (str(DOC), f'doc-{DOC}'):
            await create(document, 'Document', b, 'Organization', 'MENTIONS', {'source_doc': DOC})
            await create(b, 'Organization', document, 'Document', 'ISSUED_BY', {'source_doc': DOC})
        await create(a, 'Person', b, 'Organization', 'OWNS', {'source_doc': DOC})
        rows = await self.query('''MATCH (x)-[r]->(y) WHERE type(r) IN ['ISSUED_BY', 'OWNS'] AND x.uuid STARTS WITH $p
            OR type(r) = 'MENTIONS' AND y.uuid = $p + 'b' RETURN type(r) AS type, r.source_doc_ids AS docs ORDER BY type''')
        self.assertEqual(rows, [{'type': kind, 'docs': [DOC]} for kind in ('ISSUED_BY', 'MENTIONS', 'OWNS')])
        # A Document's uuid is not an endpoint id: the pipeline passes its paperless_id.
        for start, label in ((P + 'old', 'Document'), (b, 'Document'), (str(DOC), 'Person'), (P + 'none', 'Person'), ('doc-953999999', 'Document')):
            with self.subTest(start=start, label=label), self.assertRaisesRegex(ValueError, 'endpoints do not exist'):
                await create(start, label, b, 'Organization', 'KNOWS', {'source_doc': DOC})


if __name__ == '__main__':
    unittest.main()
