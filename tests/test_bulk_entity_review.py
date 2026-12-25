"""Bulk identity review: grouping by name key reports exactly the pairs that comparing every pair reported."""
import collections
import copy
import json
import random
import unittest
from unittest.mock import patch

from tests.runtime import configure_test_environment
configure_test_environment()

from app import entity_resolver as module
from app.entity_decisions import NO_MERGE_DECISIONS, _matches, _snapshot, entity_identity, merge_is_prohibited
from app.entity_policy import RESOLUTION_POLICY, human_alias_record, name_key

NAMES = {
    "Person": ["Jane Doe", "Doe, Jane", "Dr. Jane Doe", "JANE  DOE", "J. Doe", "J Doe", "José Núñez", "Jose\u0301 Nu\u0301n\u0303ez",
               "李小龍", "Straße", "STRASSE", "O’Neil", "O'Neil", ",", "...", "", "   ", None, 7],
    "Organization": ["Acme, Inc.", "Acme Incorporated", "ACME INC", "Acme LLC", "A B C Holdings", "ABC Holdings", "A.B.C. Holdings",
                     "Ünï GmbH", "Example", "Example.", "", None],
}


async def every_pair(store, decisions):
    """Reference copy of the loop that compared every pair."""
    report = {"merged_persons": [], "merged_orgs": [], "skipped": [], "errors": [],
              "total_merged": 0, "policy": RESOLUTION_POLICY}
    for kind in ("Person", "Organization"):
        nodes = [node for node in await store.get_entities_by_type(kind)
                 if isinstance(node.get("name"), str) and node["name"].strip() and node.get("uuid")]
        for index, left in enumerate(nodes):
            for right in nodes[index+1:]:
                prohibited = merge_is_prohibited(entity_identity(left), entity_identity(right), decisions)
                if prohibited or name_key(left.get("name", ""), kind) == name_key(right.get("name", ""), kind):
                    report["skipped"].append({"a": left["uuid"], "b": right["uuid"],
                        "reason": "human no-merge decision" if prohibited else "human identity review required"})
    report["total_skipped"] = len(report["skipped"])
    return report


class Store:
    def __init__(self, nodes, rows=()):
        self.nodes, self.rows = nodes, list(rows)

    async def get_entities_by_type(self, kind):
        return [copy.deepcopy(node) for node in self.nodes if node["entity_type"] == kind]

    async def get_node(self, node_uuid):
        for node in self.nodes:
            if node["uuid"] == node_uuid:
                return {"labels": [node["entity_type"]], "properties": copy.deepcopy(node), "relationships": []}

    async def get_entity_review_decisions(self):
        return copy.deepcopy(self.rows)


async def grouped(store):
    with patch.object(module, "graph_store", store), patch.object(module, "embeddings_store", store):
        resolver = module.EntityResolver()
        return await resolver.resolve_all_entities(), await resolver._review_decisions()


def random_node(rng, kind, at):
    name = rng.choice(NAMES[kind])
    node = {"uuid": f"{kind}-{at}", "name": name, "entity_type": kind, "aliases": rng.sample(NAMES[kind], rng.randint(0, 2)),
            "source_doc_ids": rng.sample(range(1, 6), rng.randint(0, 2))}
    if rng.random() < .1:
        node["uuid"] = rng.choice([None, "", f"{kind}-0"])  # missing, blank and repeated UUIDs
    if rng.random() < .3:
        node["identity_hints"] = [rng.choice(["1234567", "7654321"])]
    if rng.random() < .2:
        node["policy_number"] = rng.choice(["POL-1000", "POL-2000"])
    if isinstance(name, str) and rng.random() < .4:
        record = human_alias_record(name, rng.choice(["Jane Roe", "Acme"]), kind, "review", review_method="entity_review_api")
        record["status"] = rng.choice(["active", "revoked", "quarantined"])
        node["alias_records"] = [rng.choice([record, json.dumps(record)]), "not json"]
    return node


def random_row(rng, nodes):
    nodes = [node for node in nodes if node["name"] != 7]  # the pair loop raised on a veto with a numeric name
    row = {"decision": rng.choice(["split", "never_merge", "split", "ignore", "merged", "alias_revoked"]),
           "identity_status": rng.choice(["active", "active", "unresolved_legacy", "pending"])}
    for side in ("left", "right"):
        node = rng.choice(nodes)
        row[f"{side}_uuid"] = rng.choice([node["uuid"], "rebuilt"]) or "rebuilt"  # a reindex gives nodes new UUIDs
        image = entity_identity(node)
        if rng.random() < .3:
            image["names"] = []  # only the canonical name can match
        row[f"{side}_identity"] = rng.choice([image, image, image, json.dumps(image), None, {}, "not json"])
    return row


class BulkReviewTests(unittest.IsolatedAsyncioTestCase):
    async def test_random_archives_report_the_same_pairs_in_the_same_order(self):
        seen = collections.Counter()
        for seed in range(1500):
            rng = random.Random(seed)
            nodes = [random_node(rng, kind, at) for kind in NAMES for at in range(rng.randint(0, 9))]
            rows = [random_row(rng, nodes) for _ in range(rng.choice([0, 0, 1, 1, 2, 5]))] if any(node["name"] != 7 for node in nodes) else []
            store = Store(nodes, rows)
            actual, decisions = await grouped(store)
            self.assertEqual(actual, await every_pair(store, decisions), f"seed {seed}")
            seen.update(row["reason"] for row in actual["skipped"])
            seen.update("repeated uuid" for row in actual["skipped"] if row["a"] == row["b"])
            seen.update(self.conditions(nodes, decisions))
        for condition in ("human no-merge decision", "human identity review required", "repeated uuid", "uuid", "name",
                          "canonical key", "other side's source", "other type", "unresolved", "ignored pair", "revoked alias", "verified alias"):
            self.assertGreater(seen[condition], 20, f"the generator no longer reaches: {condition}")

    @staticmethod
    def conditions(nodes, decisions):
        """Which veto conditions this archive exercises."""
        for node in nodes:
            if not isinstance(node["name"], str) or not node["name"].strip() or not node["uuid"]:
                continue
            identity = entity_identity(node)
            if identity["reviewed_names"]:
                yield "verified alias"
            if any('"revoked"' in json.dumps(record) for record in node.get("alias_records", [])):
                yield "revoked alias"
            for row in decisions:
                a, b = _snapshot(row.get("left_identity")), _snapshot(row.get("right_identity"))
                if row["decision"] == "ignore" and node["uuid"] == row["left_uuid"]:
                    yield "ignored pair"
                if row["decision"] not in NO_MERGE_DECISIONS:
                    continue
                for side, image, other in (("left", a, b), ("right", b, a)):
                    if not _matches(identity, row[f"{side}_uuid"], image, other):
                        if image and image["type"] != identity["type"]:
                            yield "other type"
                        elif image and set(image["names"]) & set(identity["names"]):
                            yield "other side's source"
                    elif identity["uuid"] == row[f"{side}_uuid"]:
                        yield "uuid"
                    else:
                        yield "name" if set(image["names"]) & set(identity["names"]) else "canonical key"
                        if row["identity_status"] == "unresolved_legacy" and not other:
                            yield "unresolved"

    async def test_a_large_group_of_one_name_keeps_every_pair_and_its_veto(self):
        nodes = [{"uuid": f"p{at}", "name": "Jane Doe", "entity_type": "Person", "source_doc_ids": [at]} for at in range(60)]
        row = {"decision": "split", "identity_status": "active", "left_uuid": "p3", "right_uuid": "p9",
               "left_identity": entity_identity(nodes[3]), "right_identity": entity_identity(nodes[9])}
        store = Store(nodes, [row])
        actual, decisions = await grouped(store)
        self.assertEqual(actual, await every_pair(store, decisions))
        self.assertEqual(actual["total_skipped"], 60 * 59 // 2)

    async def test_each_node_is_read_once_however_many_pairs_there_are(self):
        nodes = [{"uuid": f"p{at}", "name": f"Person {at}", "entity_type": "Person"} for at in range(100)]
        with patch.object(module, "entity_identity", wraps=entity_identity) as identity, \
             patch.object(module, "name_key", wraps=name_key) as key:
            report, _ = await grouped(Store(nodes))
        self.assertEqual((report["skipped"], identity.call_count, key.call_count), ([], 100, 100))


if __name__ == "__main__":
    unittest.main()
