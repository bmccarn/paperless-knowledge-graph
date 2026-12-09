import asyncio
import os
import unittest
from urllib.parse import urlparse

import redis
from tests.runtime import configure_test_environment
configure_test_environment()
from app.cache import RedisCache, CorpusGeneration, cache_get, cache_set


@unittest.skipUnless(os.environ.get("REDIS_TEST_URL"), "Set REDIS_TEST_URL for disposable Redis")
class RedisStorageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url = os.environ["REDIS_TEST_URL"]
        if urlparse(url).hostname not in {"127.0.0.1", "localhost"}:
            raise ValueError("Redis storage tests require localhost")
        self.client = redis.Redis.from_url(url)
        self.cache = RedisCache(self.client, "accuracy-test", default_ttl=60)
        self.peer = RedisCache(self.client, "accuracy-test", default_ttl=60)
        await asyncio.to_thread(self.cache.clear)

    async def asyncTearDown(self):
        keys = await asyncio.to_thread(lambda: list(self.client.scan_iter(match="accuracy-test:*")))
        if keys:
            await asyncio.to_thread(self.client.delete, *keys)
        await asyncio.to_thread(self.client.close)

    async def test_namespace_clear_propagates_to_other_clients_and_values_are_copies(self):
        await cache_set(self.cache, "answer", {"items": [1]})
        value = await cache_get(self.peer, "answer")
        value["items"].append(2)
        self.assertEqual(await cache_get(self.cache, "answer"), {"items": [1]})
        await asyncio.to_thread(self.peer.clear)
        self.assertIsNone(await cache_get(self.cache, "answer"))

    async def test_entry_expires_for_both_clients_and_zero_ttl_evicts(self):
        await cache_set(self.cache, "short", "value", ttl=1)
        await cache_set(self.cache, "evicted", "value")
        self.assertEqual(await cache_get(self.peer, "short"), "value")
        self.assertEqual(await cache_get(self.peer, "evicted"), "value")
        await cache_set(self.peer, "evicted", None, ttl=0)
        self.assertIsNone(await cache_get(self.cache, "evicted"))
        await asyncio.sleep(1.2)
        self.assertIsNone(await cache_get(self.cache, "short"))
        self.assertIsNone(await cache_get(self.peer, "short"))

    async def test_failed_clear_is_published_on_recovery_for_both_clients(self):
        outage = [False]

        class FlakyRedis:
            def __getattr__(inner, name):
                if outage[0]:
                    def refuse(*args, **kwargs):
                        raise redis.ConnectionError("synthetic outage")
                    return refuse
                return getattr(self.client, name)

        flaky = RedisCache(FlakyRedis(), "accuracy-test", default_ttl=60)
        await cache_set(flaky, "answer", "stale")
        self.assertEqual(await cache_get(self.peer, "answer"), "stale")
        outage[0] = True
        await asyncio.to_thread(flaky.clear)
        self.assertIsNone(await cache_get(flaky, "answer"))
        outage[0] = False
        self.assertIsNone(await cache_get(flaky, "answer"))
        self.assertIsNone(await cache_get(self.peer, "answer"))
        await cache_set(self.peer, "answer", "fresh")
        self.assertEqual(await cache_get(flaky, "answer"), "fresh")

    async def test_corpus_change_during_delivery_withholds_cached_and_fresh_answers(self):
        from unittest.mock import AsyncMock, patch
        from tests.test_answer_finalization import SupportedAuditor
        from tests.test_query_delivery import RetrievedEngine
        import app.query as query_module

        generation, other = CorpusGeneration(self.client), CorpusGeneration(self.client)

        async def current_generation():
            return await asyncio.to_thread(generation.get)

        async def corpus_changed_elsewhere():
            await asyncio.to_thread(other.advance)
            await asyncio.to_thread(self.peer.clear)

        real_get, real_set = query_module.cache_get, query_module.cache_set
        for stage in ("cached read", "cache write"):
            with self.subTest(stage=stage), \
                    patch("app.query.query_cache", self.cache), \
                    patch("app.query.get_corpus_generation_async", current_generation), \
                    patch("app.query.strands_orchestrator", SupportedAuditor()), \
                    patch("app.query.embeddings_store.get_incomplete_document_ids", AsyncMock(return_value=set())), \
                    patch("app.query.embeddings_store.get_open_feedback_document_ids", AsyncMock(return_value=set())):
                engine = RetrievedEngine()
                if stage == "cached read":
                    self.assertFalse((await engine.query("Recorded premium?"))["cached"])
                paused, resume = asyncio.Event(), asyncio.Event()

                async def pause_after(real, cache, key, *args, **kwargs):
                    value = await real(cache, key, *args, **kwargs)
                    if (stage == "cached read" and real is real_get and value is not None) or \
                            (stage == "cache write" and real is real_set):
                        paused.set()
                        await resume.wait()
                    return value

                with patch("app.query.cache_get", lambda *a, **k: pause_after(real_get, *a, **k)), \
                        patch("app.query.cache_set", lambda *a, **k: pause_after(real_set, *a, **k)):
                    request = asyncio.create_task(engine.query("Recorded premium?" if stage == "cached read"
                                                               else "Another premium?"))
                    try:
                        await asyncio.wait_for(paused.wait(), 5)
                        await corpus_changed_elsewhere()
                    finally:
                        resume.set()
                    result = await asyncio.wait_for(request, 5)
                # One synthesis call: the warm-up answer was served from cache, or the new answer was written.
                self.assertEqual(len(engine.calls), 1)
                self.assertEqual(result["finalization"]["disposition"], "corpus_changed")
                self.assertNotIn("321", result["answer"])

    async def test_measurement_runs_do_not_touch_each_others_or_older_keys(self):
        import sys
        old = ["measure-redis-cache:namespace", "measure-redis-cache:v0:sentinel"]
        for key in old:
            await asyncio.to_thread(self.client.set, key, "keep")
        command = [sys.executable, "-m", "scripts.measure_redis_cache", "--iterations", "20",
                   "--redis-url", os.environ["REDIS_TEST_URL"]]
        try:
            root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            runs = [await asyncio.create_subprocess_exec(*command, cwd=root, stdout=asyncio.subprocess.PIPE,
                                                         stderr=asyncio.subprocess.DEVNULL) for _ in range(2)]
            outputs = [(await run.communicate())[0].decode() for run in runs]
            self.assertEqual([run.returncode for run in runs], [0, 0])
            for output in outputs:
                self.assertIn("get hit                round_trips/op=2.00", output)
            prefixes = [output.split("key prefix ")[1].split()[0] for output in outputs]
            self.assertEqual(len(set(prefixes)), 2)
            self.assertEqual([await asyncio.to_thread(self.client.get, key) for key in old], [b"keep"] * 2)
            for prefix in prefixes:
                self.assertEqual(await asyncio.to_thread(
                    lambda: list(self.client.scan_iter(match=f"{prefix}:*"))), [])
        finally:
            await asyncio.to_thread(self.client.delete, *old)

    async def test_shared_corpus_generation(self):
        first, second = CorpusGeneration(self.client), CorpusGeneration(self.client)
        before = await asyncio.to_thread(second.get)
        await asyncio.to_thread(first.advance)
        self.assertNotEqual(await asyncio.to_thread(second.get), before)
        self.assertEqual(await asyncio.to_thread(second.get), await asyncio.to_thread(first.get))


if __name__ == "__main__":
    unittest.main()
