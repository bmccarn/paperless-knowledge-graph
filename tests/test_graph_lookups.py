"""Node lookups by uuid or document id: no whole-graph scan for a match, and no node lost to a missing label."""
import ast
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
            'fields': store.get_node_fields([a, b, doc]), 'name': store.get_entity_name(a), 'missing name': store.get_entity_name(P + 'none'),
            'link': store.get_link(a, 'WORKS_FOR', b), 'document link': store.get_link(doc, 'MENTIONS', a),
            'among': store.get_links_among([a, b]), 'neighbors': store.get_neighbors(a, 1),
            'neighbors without APOC': store._get_neighbors_no_apoc(doc, 1),
            'paths': store.find_paths(a, b, max_len=4, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20),
            'no path': store.find_paths(a, P + 'two', max_len=2, k=5, exclude=[], allow_inferred=True, owner=None, timeout=20),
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
