"""Bulk identity review: grouping by name key reports exactly the pairs that comparing every pair reported."""
import collections
import copy
import json
import random
import unittest
from unittest.mock import patch

from tests.runtime import configure_test_environment
configure_test_environment()

from app import entity_decisions, entity_policy
from app import entity_resolver as module
from app.entity_decisions import NO_MERGE_DECISIONS, _matches, _snapshot, entity_identity, merge_is_prohibited
from app.entity_policy import RESOLUTION_POLICY, human_alias_record, name_key

NAMES = {
    "Person": ["Jane Doe", "Doe, Jane", "Dr. Jane Doe", "JANE  DOE", "J. Doe", "J Doe", "José Núñez", "Jose\u0301 Nu\u0301n\u0303ez",
               "李小龍", "Straße", "STRASSE", "O’Neil", "O'Neil", ",", "...", "", "   ", None],
    "Organization": ["Acme, Inc.", "Acme Incorporated", "ACME INC", "Acme LLC", "A B C Holdings", "ABC Holdings", "A.B.C. Holdings",
                     "Ünï GmbH", "Example", "Example.", "", None],
}


class Unhashable(str):
    __hash__ = None


class AnyCase(str):
    __hash__ = str.__hash__

    def __eq__(self, other):
        return self.casefold() == other.casefold()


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
    if rng.random() < .3:
        node["aliases"].append("Shared Alias")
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
    row = {"decision": rng.choice(["split", "never_merge", "split", "ignore", "merged", "alias_revoked"]),
           "identity_status": rng.choice(["active", "active", "unresolved_legacy", "pending"])}
    for side in ("left", "right"):
        node = rng.choice(nodes)
        row[f"{side}_uuid"] = rng.choice([node["uuid"], "rebuilt"]) or "rebuilt"  # a reindex gives nodes new UUIDs
        image = entity_identity(node)
        if rng.random() < .3:
            image["names"] = []  # only the canonical name can match
        row[f"{side}_identity"] = rng.choice([image, image, image, json.dumps(image), None, {}, "not json"])
    if rng.random() < .1:  # an unresolved veto that covers every node of one type
        kind = rng.choice(list(NAMES))
        covered = sorted({name for node in nodes if node["entity_type"] == kind for name in entity_identity(node)["names"]})
        return {"decision": "split", "identity_status": "unresolved_legacy", "left_uuid": "gone", "right_uuid": "gone",
                "left_identity": {"type": kind, "canonical_name": "Everyone", "names": covered, "source_doc_ids": []}, "right_identity": None}
    if rng.random() < .2:  # a shared alias on one side, and nobody on the other
        side, other = rng.sample(["left", "right"], 2)
        kind = rng.choice(list(NAMES))
        row[f"{side}_identity"] = {"type": kind, "canonical_name": "Shared Alias", "names": ["shared alias"], "source_doc_ids": []}
        row[f"{other}_uuid"] = "gone"
        row[f"{other}_identity"] = {"type": kind, "canonical_name": "Nobody", "names": ["nobody"], "source_doc_ids": []}
    return row


def plain(at):
    return {"uuid": f"p{at}", "name": f"Person {at}", "entity_type": "Person"}


def saved(name, documents=()):
    return {"type": "Person", "canonical_name": name, "names": [name.lower()], "source_doc_ids": list(documents)}


def split(at, left, right):
    return {"decision": "split", "identity_status": "active", "left_uuid": f"a{at}", "right_uuid": f"b{at}",
            "left_identity": left, "right_identity": right}


def malform(rng, row):
    """Damage one side of a veto in a way that `_matches` may or may not reach."""
    side = rng.choice(["left", "right"])
    image = dict(_snapshot(row[f"{side}_identity"])) or {"type": "Person", "names": ["jane doe"]}
    field, value = rng.choice([("canonical_name", 7), ("canonical_name", ["Jane Doe"]), ("names", 5), ("names", [["jane doe"]]),
                               ("names", "jane doe"), ("source_doc_ids", 3), ("source_doc_ids", [[1]]), ("type", ["Person"]),
                               ("type", Unhashable("Person")), ("names", [Unhashable("jane doe")]), ("canonical_name", Unhashable("Jane Doe"))])
    image[field] = value
    if field == "canonical_name" and rng.random() < .5:
        image["names"] = []
    row[f"{side}_identity"] = rng.choice([image, json.dumps(image)])
    if rng.random() < .2:
        row[f"{side}_uuid"] = Unhashable(row[f"{side}_uuid"])
    if rng.random() < .1:
        row["identity_status"] = rng.choice([None, AnyCase("UNRESOLVED_LEGACY"), AnyCase("active")])


def malform_node(rng, node):
    """Give a node a shape the graph store never returns."""
    damage = rng.choice(["uuid list", "uuid subclass", "name subclass", "nested"])
    if damage == "uuid list":
        node["uuid"] = ["old"]
    elif damage == "uuid subclass":
        node["uuid"] = Unhashable(node["uuid"] or "")
    elif damage == "name subclass":
        node["name"] = Unhashable(node["name"] or "")
    else:
        inner = {key: value for key, value in node.items() if key not in rng.sample(["name", "uuid", "aliases"], rng.randint(0, 3))}
        node["properties"] = {**inner, **rng.choice([{}, {"name": ""}, {"name": ","}, {"name": "Jane Roe"}])}


class BulkReviewTests(unittest.IsolatedAsyncioTestCase):
    archives, malformed_archives = 1500, 2000

    def setUp(self):
        small = patch.object(module, "INDEX_FROM_NODES", 0)  # these archives are small, and must reach the index
        small.start()
        self.addCleanup(small.stop)

    async def test_random_archives_report_the_same_pairs_in_the_same_order(self):
        seen = collections.Counter()
        for seed in range(self.archives):
            rng = random.Random(seed)
            nodes = [random_node(rng, kind, at) for kind in NAMES for at in range(rng.randint(0, 9))]
            rows = [random_row(rng, nodes) for _ in range(rng.choice([0, 0, 1, 1, 2, 5]))] if nodes else []
            store = Store(nodes, rows)
            with patch.object(module, "_every_pair", wraps=module._every_pair) as pairs:
                actual, decisions = await grouped(store)
            self.assertEqual(actual, await every_pair(store, decisions), f"seed {seed}")
            if pairs.called:
                seen["compared every pair"] += 1  # a name such as "," has no key
                continue
            seen["indexed"] += 1
            seen.update("covering veto" for row in rows if row["left_uuid"] == row["right_uuid"] == "gone")
            seen.update(row["reason"] for row in actual["skipped"])
            seen.update("repeated uuid" for row in actual["skipped"] if row["a"] == row["b"])
            seen.update(self.conditions(nodes, decisions))
            seen.update("absent partner" for row in rows if "gone" in (row["left_uuid"], row["right_uuid"]))
        for condition in ("human no-merge decision", "human identity review required", "repeated uuid", "uuid", "name",
                          "canonical key", "other side's source", "other type", "unresolved", "ignored pair", "revoked alias", "verified alias",
                          "absent partner", "covering veto", "indexed", "compared every pair"):
            self.assertGreater(seen[condition], 20, f"the generator no longer reaches: {condition}")

    async def test_malformed_vetoes_raise_only_when_comparing_every_pair_raised(self):
        async def outcome(report):
            try:
                return await report
            except Exception as error:
                return type(error), str(error)
        seen = collections.Counter()
        for seed in range(self.malformed_archives):
            rng = random.Random(seed)
            nodes = [random_node(rng, kind, at) for kind in NAMES for at in range(rng.randint(1, 5))]
            if rng.random() < .1:
                node = rng.choice(nodes)  # left out of the report, but a veto can save it
                node["name"] = 7
                node.pop("alias_records", None)
            rows = [random_row(rng, nodes) for _ in range(rng.randint(1, 4))]
            for row in rng.sample(rows, rng.randint(0, len(rows))):
                malform(rng, row)
            if rng.random() < .4:
                malform_node(rng, rng.choice(nodes))
            store = Store(nodes, rows)
            with patch.object(module, "graph_store", store), patch.object(module, "embeddings_store", store):
                decisions = await module.EntityResolver()._review_decisions()
                actual = await outcome(module.EntityResolver().resolve_all_entities())
            expected = await outcome(every_pair(store, decisions))
            self.assertEqual(actual, expected, f"seed {seed}")
            seen["raised" if isinstance(expected, tuple) else "vetoed" if "human no-merge decision" in str(expected) else "no veto"] += 1
        for result in ("raised", "vetoed", "no veto"):
            self.assertGreater(seen[result], 100, seen)

    async def test_a_veto_that_matches_by_uuid_holds_when_its_saved_name_is_not_text(self):
        nodes = [{"uuid": at, "name": f"Person {at}", "entity_type": "Person"} for at in ("left", "right")]
        row = {"decision": "split", "identity_status": "active", "left_uuid": "left", "right_uuid": "right",
               "left_identity": {**entity_identity(nodes[0]), "canonical_name": 7, "names": []},
               "right_identity": entity_identity(nodes[1])}
        report, _ = await grouped(Store(nodes, [row]))
        self.assertEqual(report["skipped"], [{"a": "left", "b": "right", "reason": "human no-merge decision"}])

    async def compare_work(self, nodes, rows):
        """Both reports, and how often each path called `_matches`."""
        store, counts = Store(nodes, rows), []
        for report in (grouped(store), every_pair(store, rows)):
            with patch.object(entity_decisions, "_matches", wraps=_matches) as matches:
                counts.append((await report, matches.call_count))
        ((actual, _), calls), (expected, expected_calls) = counts
        self.assertEqual(actual, expected)
        return actual["skipped"], calls, expected_calls

    async def test_vetoes_on_a_shared_alias_cost_no_more_than_comparing_every_pair(self):
        nodes = [{**plain(at), "aliases": ["Shared Alias"], "source_doc_ids": [2]} for at in range(24)]
        absent, own, other = saved("Nobody"), saved("Shared Alias", [1]), saved("Shared Alias", [2])
        for left, right in ((own, absent), (absent, own), (own, other), (other, own)):
            pairs, calls, expected = await self.compare_work(nodes, [split(at, left, right) for at in range(24)])
            self.assertEqual((pairs, calls), ([], 0))
            self.assertGreater(expected, 0)

    async def test_malformed_vetoes_do_exactly_the_work_of_comparing_every_pair(self):
        nodes = [plain(at) for at in range(12)]
        blanket = {**split("blanket", {**saved("Nobody"), "names": [f"person {at}" for at in range(12)]}, None),
                   "identity_status": "unresolved_legacy"}
        unreadable = [split(at, {**saved("Nobody"), "canonical_name": 7}, saved("Nobody")) for at in range(12)]
        organization = {**saved("Nobody"), "type": "Organization", "names": 3}
        for rows, listed in (([blanket, *unreadable], 66), ([split(at, organization, saved("Nobody")) for at in range(12)], 0)):
            pairs, calls, expected = await self.compare_work(nodes, rows)
            self.assertEqual((len(pairs), calls), (listed, expected))

    async def test_a_nested_node_without_a_name_does_not_match_a_saved_name_without_a_key(self):
        for missing in ("name", "uuid"):
            nodes = [{**plain(at), "properties": {key: value for key, value in plain(at).items() if key != missing}} for at in range(2)]
            pairs, calls, expected = await self.compare_work(nodes, [split(0, {**saved(","), "names": []}, {**saved(","), "names": []})])
            self.assertEqual((pairs, calls), ([], expected))

    async def test_text_that_cannot_be_hashed_raises_only_where_comparing_every_pair_raised(self):
        nodes = [plain(at) for at in range(3)]
        rows = [split(0, {**saved("Person 0"), "type": Unhashable("Person")}, saved("Person 1")),
                {**split(1, saved("Nobody"), saved("Nobody")), "left_uuid": Unhashable("p0"), "right_uuid": Unhashable("p2")}]
        pairs, calls, expected = await self.compare_work(nodes, rows)
        self.assertEqual((len(pairs), calls), (2, expected))
        pairs, calls, expected = await self.compare_work([{**nodes[0], "uuid": Unhashable("p0")}, *nodes[1:]], rows)
        self.assertEqual((len(pairs), calls), (2, expected))

    async def test_a_status_that_is_not_plain_text_takes_the_pair_comparison(self):
        nodes = [plain(at) for at in range(3)]
        for status in (AnyCase("UNRESOLVED_LEGACY"), None):
            rows = [{**split(0, saved("Person 0"), None), "identity_status": status}]
            with patch.object(module, "_every_pair", wraps=module._every_pair) as pairs:
                self.assertEqual(module._review_pairs(nodes, "Person", rows), (await every_pair(Store(nodes), rows))["skipped"])
            self.assertTrue(pairs.called)

    async def test_no_later_veto_is_matched_once_unresolved_vetoes_cover_every_pair(self):
        nodes = [plain(at) for at in range(12)]
        for covered in (12, 11):  # one uncovered node has no uncovered partner
            blanket = {**split("blanket", {**saved("Nobody"), "names": [f"person {at}" for at in range(covered)]}, None),
                       "identity_status": "unresolved_legacy"}
            later = [split(at, saved("Person 0"), saved("Person 1")) for at in range(50)]
            for rows in ([blanket, *later], [*later, blanket]):
                store = Store(nodes, rows)
                with patch.object(entity_policy, "name_key", wraps=name_key) as key:
                    report, _ = await grouped(store)
                self.assertEqual(report, await every_pair(store, rows))
                self.assertEqual((report["total_skipped"], key.call_count), (66, 1))  # only the covering veto's saved name

    async def test_no_later_veto_is_matched_once_one_veto_covers_every_pair(self):
        nodes = [{**plain(at), "entity_type": "Organization", "aliases": ["Shared Alias"]} for at in range(12)]
        shared = {**saved("Shared Alias"), "type": "Organization"}
        store = Store(nodes, [split(at, shared, shared) for at in range(50)])
        with patch.object(entity_policy, "name_key", wraps=name_key) as key:
            report, decisions = await grouped(store)
        self.assertEqual(report, await every_pair(store, decisions))
        self.assertEqual((report["total_skipped"], key.call_count), (66, 2))  # the saved name of each side of the first veto

    async def test_only_malformed_data_compares_every_pair(self):
        nodes = [plain(at) for at in range(3)]
        legacy = {key: value for key, value in saved("Person 0").items() if key != "canonical_name"}  # as first written
        good, bad = split(0, legacy, saved("Person 1")), split(0, saved("Person 0"), {**saved("Person 1"), "names": "person 1"})
        odd = [{**nodes[0], "uuid": ["old"]}, *nodes[1:]]
        for case, rows, slow in ((nodes, [], False), (nodes, [good], False), (nodes, [bad], True), (odd, [], True)):
            with patch.object(module, "_every_pair", wraps=module._every_pair) as pairs:
                actual, _ = await grouped(Store(case, rows))
            self.assertEqual(pairs.called, slow)
            self.assertEqual(actual, await every_pair(Store(case), rows))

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


class GroupSizeTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_small_group_builds_identities_only_to_compare_pairs(self):
        with patch.object(module, "entity_identity", wraps=entity_identity) as identity:
            await grouped(Store([plain(at) for at in range(11)]))
        self.assertEqual(identity.call_count, 11 * 10)  # two for each pair

    async def test_a_small_group_compares_every_pair_and_a_larger_one_uses_the_index(self):
        for size in (11, 12, 13):
            reasons = set()
            for seed in range(3):
                rng = random.Random(seed)
                nodes = [{**plain(at), "name": f"Person {at}" if at < 3 else rng.choice(["Jane Doe", "Doe, Jane"]), "source_doc_ids": [at % 3],
                          "aliases": rng.sample(["Shared Alias", "Jane Roe"], rng.randint(0, 2))} for at in range(size)]
                rows = [split(0, saved("Shared Alias", [1]), saved("Jane Roe", [2])),
                        split(1, entity_identity(nodes[0]), entity_identity(nodes[1])),
                        {**split(2, saved("Person 2"), None), "identity_status": "unresolved_legacy"}]
                store = Store(nodes, rows)
                with patch.object(module, "_every_pair", wraps=module._every_pair) as pairs:
                    actual, decisions = await grouped(store)
                self.assertEqual(actual, await every_pair(store, decisions))
                reasons |= {row["reason"] for row in actual["skipped"]}
                # The empty Organization group is always small.
                self.assertEqual("Person" in [call.args[1] for call in pairs.call_args_list], size < 12)
            self.assertEqual(reasons, {"human no-merge decision", "human identity review required"})


if __name__ == "__main__":
    unittest.main()
