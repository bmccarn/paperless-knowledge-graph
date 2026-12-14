"""Offline measurements. Run with PYTHONPATH pointing to the checkout under test."""
import asyncio
import gc
import json
from statistics import median
from time import perf_counter
import tracemalloc
from unittest.mock import AsyncMock, MagicMock, patch

from tests.runtime import configure_test_environment

configure_test_environment()
from app import pipeline, query
from app.graph import GraphStore
from tests.test_graph_relationships import records, row, rows


async def measure(run, samples=9, *, memory=False):
    """Keep allocation tracking out of the timed samples."""
    for _ in range(3):
        await run()
    times = []
    for _ in range(samples):
        gc.collect()
        start = perf_counter()
        await run()
        times.append((perf_counter() - start) * 1000)
    result = {"samples": samples, "median_ms": round(median(times), 3)}
    if memory:
        gc.collect()
        tracemalloc.start()
        await run()
        result["peak_kib"] = round(tracemalloc.get_traced_memory()[1] / 1024)
        tracemalloc.stop()
    return result


async def relationships():
    edges = [row(f"n{i:05d}", "EMPLOYED_BY", "focus", support_records=records(i + 1, i + 2, i + 3))
             for i in range(6000)]
    store = GraphStore()
    session = AsyncMock()
    session.run.side_effect = lambda statement, **params: rows([] if "MATCH (d:Document)" in statement else edges)
    store.driver = MagicMock()
    store.driver.session.return_value.__aenter__.return_value = session

    async def page(after, last):
        data = await store.get_relationships(after=after, limit=500)
        assert data["total"] == 6000 and len(data["relationships"]) == 500
        assert data["next"] == last and len(data["relationships"][0]["records"]) == 3

    with patch.object(store, "get_owner_matches", AsyncMock(return_value=("found", None, []))):
        return {
            "first": await measure(lambda: page("", "n00499~EMPLOYED_BY~focus"), memory=True),
            "after_5000": await measure(lambda: page("n04999~EMPLOYED_BY~focus", "n05499~EMPLOYED_BY~focus"), memory=True),
        }


async def batch():
    docs = [{"id": i, "title": f"Synthetic doc {i}"} for i in range(10000)]
    expected = list(range(len(docs)))

    async def process(doc, **kwargs):
        await asyncio.sleep(0)
        return {"status": "processed", "doc_id": doc["id"]}

    async def run():
        result = await pipeline._process_document_batch(docs, set(), None, asyncio.Event(), set())
        assert [item["doc_id"] for item in result] == expected

    with patch.object(pipeline, "process_document", process), patch.object(pipeline.settings, "max_concurrent_docs", 4):
        return await measure(run, memory=True)


async def retrieval():
    engine = object.__new__(query.QueryEngine)
    question = "What were Vale Works' W-2 wages for 2022?"
    content = "Wage and income records can appear on different schedules. " * 60
    hits = [{"document_id": i + 1, "chunk_index": 0, "content": content, "similarity": .3, "rank_score": .2}
            for i in range(150)]
    context = {"vector_results": hits, "keyword_results": hits}

    async def merge():
        result = engine._merge_context(context, context)
        assert len(result["vector_results"]) == len(result["keyword_results"]) == 150

    async def rank():
        ranked = engine._merge_and_rank(hits, hits, question)
        assert len(ranked) == 150

    async def full_text():
        ranked = engine._rank_full_document_chunks(question, [content] * 150)
        assert len(ranked) == 150

    async def lookup(*args, **kwargs):
        await asyncio.sleep(.01)
        return []

    with (patch.object(engine, "_cached_vector_search", lookup),
          patch.object(query.embeddings_store, "keyword_search", lookup),
          patch.object(query.embeddings_store, "entity_vector_search", lookup),
          patch.object(query.embeddings_store, "entity_keyword_search", lookup)):
        return {
            "merge": await measure(merge, 21),
            "rank": await measure(rank),
            "full_text": await measure(full_text),
            "light_mock": await measure(lambda: engine._retrieve_light(question), 11),
        }


async def main():
    print(json.dumps({
        "relationships": await relationships(),
        "batch": await batch(),
        "retrieval": await retrieval(),
    }, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
