#!/usr/bin/env python3
"""Count queries and wall time per document for entity resolution on a large Person label.

Run against disposable local Neo4j and PostgreSQL (pgvector) only:
  python3 -m scripts.measure_entity_resolution --neo4j-bolt bolt://127.0.0.1:7687 \
      --postgres-dsn postgresql://postgres@127.0.0.1:5432/kg_test
Every seeded node and the PostgreSQL schema belong to this run and are removed on exit.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import itertools
import json
import statistics
import time
import uuid
from unittest.mock import AsyncMock, patch
from urllib.parse import urlparse

from tests.runtime import configure_test_environment  # noqa: E402

configure_test_environment()
import asyncpg  # noqa: E402
from neo4j import AsyncGraphDatabase  # noqa: E402

from app import entity_resolver as resolver_module  # noqa: E402
from app.embeddings import EmbeddingsStore, INIT_SQL  # noqa: E402
from app.entity_policy import human_alias_record  # noqa: E402
from app.graph import GraphStore  # noqa: E402

SYLLABLES = ["ba", "do", "fe", "gi", "ho", "ju", "ka", "le", "mi", "no", "pa", "qu", "ri", "su", "ta", "vo", "wi", "xa", "ye", "zu"]
FIRST_DOC = 880000


def word(index: int, width: int) -> str:
    """A pronounceable letters-only word that is unique for each index below 20**width."""
    digits = []
    for _ in range(width):
        index, rest = divmod(index, len(SYLLABLES))
        digits.append(SYLLABLES[rest])
    return "".join(digits).capitalize()


def person_name(index: int) -> str:
    return f"{word(index % 400, 2)} {word(index // 400 + 1, 3)}"


class Counter:
    def __init__(self):
        self.neo4j_queries = self.neo4j_rows = self.postgres_queries = 0  # rows: those read by iterating a result; postgres: fetch, fetchrow, fetchval and execute, not BEGIN or COMMIT


class CountedRows:
    def __init__(self, result, counter):
        self._result, self._counter = result, counter

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        async for row in self._result:
            self._counter.neo4j_rows += 1
            yield row

    def __getattr__(self, name):
        return getattr(self._result, name)


class CountedSession:
    def __init__(self, session, counter):
        self._session, self._counter = session, counter

    async def __aenter__(self):
        await self._session.__aenter__()
        return self

    async def __aexit__(self, *args):
        return await self._session.__aexit__(*args)

    async def run(self, *args, **kwargs):
        self._counter.neo4j_queries += 1
        return CountedRows(await self._session.run(*args, **kwargs), self._counter)

    def __getattr__(self, name):
        return getattr(self._session, name)


class CountedDriver:
    def __init__(self, driver, counter):
        self._driver, self._counter = driver, counter

    def session(self, *args, **kwargs):
        return CountedSession(self._driver.session(*args, **kwargs), self._counter)

    async def close(self):
        await self._driver.close()


class CountedConnection:
    def __init__(self, conn, counter):
        self._conn, self._counter = conn, counter

    def __getattr__(self, name):
        attr = getattr(self._conn, name)
        if name not in {"fetch", "fetchrow", "fetchval", "execute"}:
            return attr

        def counted(*args, **kwargs):
            self._counter.postgres_queries += 1
            return attr(*args, **kwargs)
        return counted


class CountedPool:
    def __init__(self, pool, counter):
        self._pool, self._counter = pool, counter

    def acquire(self):
        pool, counter = self._pool, self._counter

        class Acquired:
            async def __aenter__(self):
                self.inner = pool.acquire()
                return CountedConnection(await self.inner.__aenter__(), counter)

            async def __aexit__(self, *args):
                return await self.inner.__aexit__(*args)
        return Acquired()

    def __getattr__(self, name):
        return getattr(self._pool, name)


def fixture(person_count: int, prefix: str, special: int):
    """Seeded Person nodes. `special` nodes (or pairs) each hold a verified alias, a revoked alias,
    two identical names, and a reviewed split."""
    nodes = []

    def add(name, docs, **extra):
        nodes.append({"uuid": f"{prefix}{len(nodes):06d}", "name": name, "entity_type": "Person",
                      "aliases": [], "alias_records": [], "source_doc_ids": docs, **extra})
        return nodes[-1]
    plain = person_count - 6 * special
    for index in range(plain):
        add(person_name(index), [FIRST_DOC - 1 - index % 500])
    base = plain
    alias_nodes, revoked_nodes, twins, vetoed = [], [], [], []
    for index in range(special):
        canonical = add(person_name(base + index), [FIRST_DOC - 1])
        record = human_alias_record(canonical["name"], f"{word(index, 3)} {word(7, 3)}", "Person", f"review-{index}",
                                    review_method="entity_review_api")
        canonical["alias_records"] = [json.dumps(record, sort_keys=True)]
        canonical["aliases"] = [record["alias"]]
        alias_nodes.append((canonical, record["alias"]))
    base += special
    for index in range(special):
        canonical = add(person_name(base + index), [FIRST_DOC - 1])
        record = {"alias": f"{word(index, 3)} {word(9, 3)}", "canonical_name": canonical["name"], "type": "Person",
                  "status": "revoked", "review_id": f"revoked-{index}", "review_method": "entity_review_api"}
        canonical["alias_records"] = [json.dumps(record, sort_keys=True)]
        canonical["aliases"] = [record["alias"]]
        revoked_nodes.append((canonical, record["alias"]))
    base += special
    for index in range(special):
        name = person_name(base + index)
        twins.append((add(name, [FIRST_DOC - 2]), add(name, [FIRST_DOC - 3])))
    base += special
    for index in range(special):
        name = person_name(base + index)
        vetoed.append((add(name, [FIRST_DOC - 4]), add(name, [FIRST_DOC - 5])))
    return nodes, alias_nodes, revoked_nodes, twins, vetoed


def document_inputs(index: int, plain: int, special: int, alias_nodes, revoked_nodes, twins, vetoed):
    """The same mentions per document in every run: 16 plain ones, and 8 more when `special` is not 0."""
    doc_id = FIRST_DOC + index
    mentions = []
    for offset in range(8):  # existing identity, spelled the same
        mentions.append(person_name((index * 97 + offset * 13) % plain))
    for offset in range(4):  # existing identity, spelled "Last, First"
        first, last = person_name((index * 89 + offset * 17 + 5) % plain).split(" ")
        mentions.append(f"{last}, {first}")
    for offset in range(4):  # not in the graph
        mentions.append(f"Nu{word(index * 7 + offset, 2)} {word(index * 5 + offset + 500, 3)}")
    for offset in range(2 if special else 0):  # verified alias of an existing identity
        mentions.append(alias_nodes[(index * 3 + offset) % special][1])
    for offset in range(2 if special else 0):  # revoked alias: must not match
        mentions.append(revoked_nodes[(index * 3 + offset) % special][1])
    for offset in range(2 if special else 0):  # two identical names in the graph: ambiguous
        mentions.append(twins[(index * 3 + offset) % special][0]["name"])
    for offset in range(2 if special else 0):  # a reviewed split pair of identical names
        mentions.append(vetoed[(index * 3 + offset) % special][0]["name"])
    return doc_id, mentions


async def describe(driver, prefix: str, resolved: str, seeded: set) -> str:
    """The seeded node a mention bound to, or the status of the node it created (read outside the counters)."""
    if resolved in seeded:
        return "seeded " + resolved[len(prefix):]
    async with driver.session() as session:
        row = await (await session.run("MATCH (n {uuid: $uuid}) RETURN n.resolution_status AS status, n.name AS name",
                                       uuid=resolved)).single()
    return f"new {row['status']} {row['name']}"


async def main_async(args) -> int:
    counter = Counter()
    prefix = f"measure-entities-{uuid.uuid4().hex}-"
    schema = f"measure_entities_{uuid.uuid4().hex[:12]}"
    raw_driver = AsyncGraphDatabase.driver(args.neo4j_bolt, auth=None)
    admin = await asyncpg.connect(args.postgres_dsn)
    await admin.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public; CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
    await admin.execute(f"CREATE SCHEMA {schema}")
    store = EmbeddingsStore()
    store.pool = await asyncpg.create_pool(args.postgres_dsn, min_size=1, max_size=2,
                                           server_settings={"search_path": f"{schema},public"})
    try:
        async with store.pool.acquire() as conn:
            await conn.execute(INIT_SQL)
        graph = GraphStore()
        graph.review_store = store
        graph.new_uuid = lambda: prefix + uuid.uuid4().hex
        graph.driver = CountedDriver(raw_driver, counter)
        nodes, alias_nodes, revoked_nodes, twins, vetoed = fixture(args.persons, prefix, args.special)
        plain = args.persons - 6 * args.special
        async with raw_driver.session() as session:
            await session.run("UNWIND $rows AS row CREATE (n:Person) SET n = row", rows=nodes)
        for left, right in vetoed:
            await store.add_entity_review_decision(left["uuid"], right["uuid"], "split", "fixture", provenance="human_review",
                                                   review_id=str(uuid.uuid4()), review_method="entity_review_api",
                                                   identity_status="active",
                                                   left_identity=resolver_module.entity_identity(left),
                                                   right_identity=resolver_module.entity_identity(right))
        resolver = resolver_module.EntityResolver()
        seeded = {node["uuid"] for node in nodes}
        durations, queries, rows, pg, outcomes = [], [], [], [], []
        with patch.object(resolver_module, "graph_store", graph), patch.object(resolver_module, "embeddings_store", store), \
                patch.object(store, "generate_embedding", AsyncMock(return_value=[.01] + [0.] * 3071)):
            store.pool = CountedPool(store.pool, counter)
            for index in range(args.documents):
                doc_id, mentions = document_inputs(index, plain, args.special, alias_nodes, revoked_nodes, twins, vetoed)
                counter.neo4j_queries = counter.neo4j_rows = counter.postgres_queries = 0
                started = time.perf_counter()
                resolved = [await resolver.resolve(name, "Person", doc_id) for name in mentions]
                durations.append(time.perf_counter() - started)
                queries.append(counter.neo4j_queries)
                rows.append(counter.neo4j_rows)
                pg.append(counter.postgres_queries)
                # Read after the timer and the counters stop, so these queries are in neither.
                for name, found in zip(mentions, resolved):
                    outcomes.append([name, await describe(raw_driver, prefix, found, seeded)])
            store.pool = store.pool._pool
        signature = hashlib.sha256(json.dumps(outcomes).encode()).hexdigest()[:16]
        created = sum(1 for _, found in outcomes if found.startswith("new"))
        print(f"{args.persons} Person nodes ({6 * args.special} in review fixtures, {args.special} split decisions, "
              f"{args.special} revoked aliases), {args.documents} documents x {len(mentions)} mentions, "
              f"{created} mentions created a node, result signature {signature}")
        print(f"per document: wall mean={statistics.fmean(durations) * 1000:8.1f} ms  p50={statistics.median(durations) * 1000:8.1f} ms  "
              f"max={max(durations) * 1000:8.1f} ms")
        print(f"per document: neo4j queries={statistics.fmean(queries):6.1f}  neo4j rows iterated={statistics.fmean(rows):9.1f}  "
              f"postgres statements={statistics.fmean(pg):6.1f}")
        if args.outcomes:
            with open(args.outcomes, "w") as handle:
                json.dump(outcomes, handle)
    finally:
        async with raw_driver.session() as session:
            await session.run("MATCH (n) WHERE n.uuid STARTS WITH $prefix DETACH DELETE n", prefix=prefix)
        await store.close()
        await admin.execute(f"DROP SCHEMA {schema} CASCADE")
        await admin.close()
        await raw_driver.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--neo4j-bolt", required=True)
    parser.add_argument("--postgres-dsn", required=True)
    parser.add_argument("--persons", type=int, default=5000)
    parser.add_argument("--documents", type=int, default=10)
    parser.add_argument("--special", type=int, default=10,
                        help="seeded verified-alias, revoked-alias, same-name and split-pair groups; 0 seeds no review decisions")
    parser.add_argument("--outcomes", help="write the per-mention results to this JSON file for a before/after diff")
    args = parser.parse_args()
    for url in (args.neo4j_bolt, args.postgres_dsn):
        if urlparse(url).hostname not in {"127.0.0.1", "localhost", "::1"}:
            parser.error("measure against disposable local datastores only")
    return asyncio.run(main_async(args))


if __name__ == "__main__":
    raise SystemExit(main())
