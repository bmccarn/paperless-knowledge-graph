"""Duplicate candidates: the batch comparison returns what comparing every pair with token_sort_ratio returned."""
import copy
import random
import sys
import unittest
from unittest.mock import patch

from tests.runtime import configure_test_environment
configure_test_environment()

from rapidfuzz import fuzz

from app import graph as module

SPACES = [chr(c) for c in range(sys.maxunicode + 1) if chr(c).isspace()]


class Rows:
    """The one read, answered from memory."""
    def __init__(self, rows):
        self.rows = rows

    def session(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def run(self, query):
        async def rows():
            for row in copy.deepcopy(self.rows):
                yield row
        return rows()


def row(uid, name, label="Person"):
    return {"uuid": uid, "labels": [label], "name": name, "properties": {"name": name}}


def every_pair(rows, ignored, limit):
    """The double loop this scan replaced."""
    groups = {}
    for r in rows:
        if len(r["name"]) >= 3:
            entity = {**r, "properties": {**r["properties"], "uuid": r["uuid"]}}
            groups.setdefault(r["labels"][0], []).append(entity)
    found = []
    for label, group in groups.items():
        for i, left in enumerate(group):
            for right in group[i + 1:]:
                pair = tuple(sorted([left["uuid"], right["uuid"]]))
                if pair[0] == pair[1] or pair in ignored:
                    continue
                score = fuzz.token_sort_ratio(left["name"], right["name"])
                if score >= 82:
                    found.append({"score": score, "label": label, "left": left, "right": right})
    found.sort(key=lambda c: c["score"], reverse=True)
    return found[:limit]


class ReviewCandidateTests(unittest.IsolatedAsyncioTestCase):
    async def scan(self, rows, ignored=frozenset(), limit=10**9):
        store = module.GraphStore()
        store.driver = Rows(rows)
        return await store.get_entity_review_candidates(set(ignored), limit=limit)

    async def test_random_names_match_the_pairwise_scan(self):
        rng = random.Random(5)
        found = 0
        for _ in range(300):
            alphabet, spaces = rng.choice([
                ("abcdeé.,'-&\x00", [s for s in SPACES if s <= "\xff"]),  # one byte per character
                ("abcdeéßİ中😀\u200b", SPACES),
                ("abcde", [" "]),
            ])
            base = ["".join(rng.choice(spaces if rng.random() < .2 else alphabet) for _ in range(rng.randint(0, 25)))
                    for _ in range(5)]
            rows = []
            for i in range(40):
                name = list(rng.choice(base))
                for _ in range(rng.randint(0, 2)):
                    name.insert(rng.randint(0, len(name)), rng.choice("abc é中\xa0"))
                name = "".join(name)
                if rng.random() < .3:
                    name = " ".join(name.split()[::-1])
                rows.append(row(str(rng.randrange(60)), name, rng.choice(["Person", "Organization"])))
            ignored = {tuple(sorted([str(rng.randrange(60)), str(rng.randrange(60))])) for _ in range(200)}
            for limit in (10**9, 7):
                expected = every_pair(rows, ignored, limit)
                self.assertEqual(await self.scan(rows, ignored, limit), expected)
            found += len(every_pair(rows, ignored, 10**9))
        self.assertGreater(found, 1000)

    async def test_a_score_of_exactly_82_is_kept_and_blank_names_match(self):
        rows = [row("1", "a" * 41 + "b" * 9), row("2", "a" * 41 + "c" * 9), row("3", "   "), row("4", "\t\t\t"),
                row("5", "ab")]
        found = await self.scan(rows)
        self.assertEqual(found, every_pair(rows, set(), 10**9))
        self.assertEqual([(c["left"]["uuid"], c["right"]["uuid"], round(c["score"], 9)) for c in found],
                         [("3", "4", 100), ("1", "2", 82)])

    async def test_no_pair_is_compared_from_python(self):
        rows = [row(str(i), f"Synthetic Company {i}") for i in range(50)]
        with patch.object(module.fuzz, "token_sort_ratio", wraps=fuzz.token_sort_ratio) as pairwise:
            self.assertEqual(len(await self.scan(rows)), 50 * 49 // 2)
        pairwise.assert_not_called()


if __name__ == "__main__":
    unittest.main()
