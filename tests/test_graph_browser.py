"""Exercise the actual graph browsing methods against disposable Neo4j 5.

Imports the real application module with synthetic client settings and uses a
small HTTP driver adapter. Cypher runs in Neo4j; it is not simulated.
See docs/audits/graph-validation.md.
"""
import json
import os
import unittest
from urllib.request import Request, urlopen
from urllib.parse import urlparse

from tests.runtime import configure_test_environment

configure_test_environment()

from app.graph import GraphStore, source_dates

TEST_URL = os.environ.get("NEO4J_TEST_URL", "")


class QueryError(Exception):
    def __init__(self, error):
        self.code = error["code"]
        super().__init__(error["message"])


class Result:
    def __init__(self, rows):
        self.rows = rows

    async def data(self):
        return self.rows

    async def single(self):
        return self.rows[0] if self.rows else None

    def __aiter__(self):
        async def rows():
            for row in self.rows:
                yield row
        return rows()


class HttpDriver:
    def __init__(self, missing_apoc=False, injected_error=None):
        self.missing_apoc = missing_apoc
        self.injected_error = injected_error

    def execute(self, query, parameters=None):
        request = Request(TEST_URL, data=json.dumps({"statements": [{"statement": query, "parameters": parameters or {}}]}).encode(), headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=30) as response:
            result = json.load(response)
        if result["errors"]:
            raise QueryError(result["errors"][0])
        result = result["results"][0]
        return [dict(zip(result["columns"], row["row"])) for row in result["data"]]

    def session(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def run(self, query, **parameters):
        if "apoc.path.subgraphAll" in query:
            if self.injected_error:
                raise QueryError(self.injected_error)
            if self.missing_apoc:
                # Execute an actually missing procedure so the real server emits its error.
                query = query.replace("apoc.path.subgraphAll", "audit_missing.subgraphAll")
        return Result(self.execute(query, parameters))


def node_ids(graph):
    return {node["props"].get("uuid") or f"doc-{node['props']['paperless_id']}" for node in graph["nodes"]}


@unittest.skipUnless(TEST_URL, "Set NEO4J_TEST_URL to a disposable local Neo4j HTTP transaction endpoint")
class GraphBrowserTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        if urlparse(TEST_URL).hostname not in {"127.0.0.1", "localhost"}:
            raise ValueError("Graph tests require a disposable localhost database")
        cls.driver = HttpDriver()
        if cls.driver.execute("MATCH (n) RETURN count(n) AS count")[0]["count"]:
            raise ValueError("Refusing to seed a nonempty database; use the documented disposable container")
        cls.driver.execute("""
            CREATE (p:Person {uuid: 'audit-person', name: 'Alex Example'}),
                   (o:Organization {uuid: 'audit-org', name: 'Example Utility'}),
                   (d:Document {paperless_id: 100001, title: 'January statement'}),
                   (e:Document {paperless_id: 100002, title: 'February statement'}),
                   (:Document {paperless_id: 100003, title: 'Isolated document'}),
                   (p)-[:CUSTOMER_OF {source_doc: 100001, implied: true}]->(o),
                   (d)-[:INVOICED_BY {source_doc: 100001}]->(o),
                   (e)-[:INVOICED_BY {source_doc: 100002}]->(o)
        """)

    def store(self, **kwargs):
        store = GraphStore()
        store.driver = HttpDriver(**kwargs)
        return store

    @classmethod
    def tearDownClass(cls):
        cls.driver.execute("MATCH (n) WHERE n.uuid IN ['audit-person', 'audit-org'] OR n.paperless_id IN [100001, 100002, 100003] DETACH DELETE n")

    async def test_relationship_type_counts_include_every_stored_type(self):
        self.assertEqual(await self.store().get_relationship_types(), [
            {"type": "INVOICED_BY", "count": 2},
            {"type": "CUSTOMER_OF", "count": 1},
        ])

    async def test_relationship_type_count_ties_sort_by_type(self):
        self.driver.execute("CREATE (n:RelationshipTypeAudit)-[:AAAA_TEST]->(n)")
        try:
            rows = await self.store().get_relationship_types()
            self.assertEqual(rows, [
                {"type": "INVOICED_BY", "count": 2},
                {"type": "AAAA_TEST", "count": 1},
                {"type": "CUSTOMER_OF", "count": 1},
            ])
        finally:
            self.driver.execute("MATCH (n:RelationshipTypeAudit) DETACH DELETE n")

    async def test_entity_search_keeps_exact_names_together_ahead_of_partial_matches(self):
        self.driver.execute("""
            UNWIND range(1, 24) AS i
            CREATE (:SearchAudit {uuid: 'a-match-' + toString(i), name: 'Alex Example ' + toString(i)})
        """)
        try:
            async def first_two():
                page = await self.store().search_nodes(
                    '  ALEX Example ', limit=2, exclude_documents=True, graph_fields=True, include_page=True)
                self.assertTrue(page["has_more"])
                return [row["properties"]["uuid"] for row in page["results"]]

            self.assertEqual(await first_two(), ["audit-person", "a-match-1"])
            self.driver.execute("CREATE (:SearchAudit {uuid: 'z-record', display_name: ' Alex Example '})")
            self.assertEqual(await first_two(), ["audit-person", "z-record"])
        finally:
            self.driver.execute("MATCH (n:SearchAudit) DETACH DELETE n")

    async def test_exact_supported_alias_ranks_before_a_sourceless_namesake_and_partial_matches(self):
        self.driver.execute("""
            CREATE (:SearchAudit {uuid:'a', name:'Rory Vale'}),
                   (:SearchAudit {uuid:'b', name:'Rory West', aliases:['Rory Wood','Rory Vale'], source_doc_ids:[123]}),
                   (:SearchAudit {uuid:'c', name:'Rory Vale Jr', source_doc_ids:[124,125]})
        """)
        try:
            rows = await self.store().search_nodes('rory VALE', node_type="SearchAudit",
                                                   exclude_documents=True, graph_fields=True)
            self.assertEqual([row["properties"]["uuid"] for row in rows], ["b", "a", "c"])
            self.assertEqual(rows[0]["matched_alias"], "Rory Vale")
        finally:
            self.driver.execute("MATCH (n:SearchAudit) DETACH DELETE n")

    async def test_search_recognizes_short_form_codes_and_non_latin_names(self):
        self.driver.execute("""
            CREATE (:Document {paperless_id: 100004, title: '2025 W-2'}),
                   (:Organization {uuid: 'audit-org-east', name: '青空商店'})
        """)
        try:
            forms = await self.store().search_nodes("W-2", node_type="Document")
            self.assertEqual([row["properties"]["paperless_id"] for row in forms], [100004])
            shops = await self.store().search_nodes("青空商店", exclude_documents=True, graph_fields=True)
            self.assertEqual([row["properties"]["uuid"] for row in shops], ["audit-org-east"])
        finally:
            self.driver.execute("""
                MATCH (n) WHERE n.uuid = 'audit-org-east' OR n.paperless_id = 100004 DETACH DELETE n
            """)

    async def test_document_date_sort_reads_stored_date_forms(self):
        dates = ["2026-03-15", "May 4, 2026", "21 OCT 17", "October 22, 2026", "1 Jan 2026", "", "Spring 2025",
                 "Sept 9, 2026"]
        self.driver.execute("""UNWIND range(0, size($dates) - 1) AS i
            CREATE (:Document:DateSortAudit {paperless_id: 200000 + i, title: 'Datesortaudit ' + i, date: $dates[i]})""",
                            {"dates": dates})
        try:
            page = await self.store().search_nodes("datesortaudit", node_type="Document", sort="date",
                                                   direction="asc", include_page=True)
            self.assertEqual([row["properties"]["date"] for row in page["results"]], [
                "", "21 OCT 17", "1 Jan 2026", "2026-03-15", "May 4, 2026", "Sept 9, 2026", "October 22, 2026",
                "Spring 2025"])
            self.assertEqual(await source_dates(self.store(), list(range(200000, 200008))), {
                "200000": "2026-03-15", "200001": "2026-05-04", "200002": "2017-10-21",
                "200003": "2026-10-22", "200004": "2026-01-01", "200007": "2026-09-09",
            })
        finally:
            self.driver.execute("MATCH (n:DateSortAudit) DETACH DELETE n")

    async def test_document_neighbors_preserve_identity_and_sources(self):
        graph = await self.store().get_neighbors("doc-100001", 1)
        self.assertEqual(node_ids(graph), {"doc-100001", "audit-org"})
        self.assertEqual(len(graph["relationships"]), 1)
        edge = graph["relationships"][0]
        self.assertEqual((edge["start"], edge["end"]), ("doc-100001", "audit-org"))
        self.assertEqual(edge["props"]["source_doc"], 100001)
        self.assertTrue(edge["id"])

    async def test_expansion_edge_ids_are_stable_and_unique(self):
        store = self.store()
        first = await store.get_neighbors("audit-org", 1)
        second = await store.get_neighbors("audit-org", 1)
        ids = [edge["id"] for edge in first["relationships"]]
        self.assertEqual(len(ids), 3)
        self.assertEqual(len(set(ids)), 3)
        self.assertEqual(set(ids), {edge["id"] for edge in second["relationships"]})

    async def test_no_apoc_matches_one_hop_contract(self):
        graph = await self.store(missing_apoc=True).get_neighbors("doc-100001", 1)
        self.assertEqual(node_ids(graph), {"doc-100001", "audit-org"})
        self.assertEqual(len(graph["relationships"]), 1)
        self.assertEqual(graph["relationships"][0]["start"], "doc-100001")

    async def test_no_apoc_retains_isolated_node(self):
        graph = await self.store(missing_apoc=True).get_neighbors("doc-100003", 1)
        self.assertEqual(node_ids(graph), {"doc-100003"})
        self.assertEqual(graph["relationships"], [])

    async def test_unrelated_database_errors_are_not_hidden(self):
        with self.assertRaises(QueryError):
            await self.store(injected_error={"code": "Neo.ClientError.Security.Unauthorized", "message": "Synthetic authorization error"}).get_neighbors("audit-org", 1)

    async def test_node_details_report_real_edge_direction(self):
        detail = await self.store().get_node("audit-person")
        self.assertEqual(detail["relationships"][0]["direction"], "out")
        detail = await self.store().get_node("doc-100001")
        self.assertEqual(detail["properties"]["paperless_id"], 100001)


if __name__ == "__main__":
    unittest.main()
