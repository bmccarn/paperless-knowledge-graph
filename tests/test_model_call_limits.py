"""Model calls end within a deadline and make a bounded number of attempts.

Each test talks to a synthetic local endpoint through the real OpenAI client."""
import asyncio
import json
import time
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch

from openai import APITimeoutError

from tests.runtime import configure_test_environment

configure_test_environment()

from app.config import settings


COMPLETION = {"id": "synthetic", "object": "chat.completion", "created": 0, "model": "synthetic",
              "choices": [{"index": 0, "finish_reason": "stop",
                           "message": {"role": "assistant", "content": "synthetic answer"}}]}


class Calls(list):
    """Request lines the endpoint received, and the backoff delays the retry helper asked for."""
    sleeps: list
    models: list


@asynccontextmanager
async def endpoint(status=None, real_sleep=False, message="synthetic failure", reply_delay=0, retry_after=None):
    """A local endpoint. status=None accepts requests and never answers; "drip" answers one byte at a time
    for ever; a number replies with that status; a list replies with each status in turn, then repeats the
    last one. Status 200 returns a chat completion. real_sleep keeps the retry helper's backoff delay."""
    requests = Calls()
    requests.sleeps = []
    requests.models = []
    statuses = list(status) if isinstance(status, list) else [status]

    async def no_delay(seconds):
        requests.sleeps.append(seconds)

    async def handle(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            length = next((int(line.split(b":")[1]) for line in head.split(b"\r\n")
                           if line.lower().startswith(b"content-length")), 0)
            requests.models.append(json.loads(await reader.readexactly(length) or b"{}").get("model"))
            requests.append(head.split(b"\r\n")[0])
            status = statuses[min(len(requests), len(statuses)) - 1]
            if status is None:
                await reader.read()  # hold the connection open without answering
                return
            await asyncio.sleep(reply_delay)
            if status == "drip":
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n")
                while True:
                    writer.write(b" ")
                    await writer.drain()
                    await asyncio.sleep(0.05)
            body = json.dumps(COMPLETION if status == 200 else {"error": {"message": message}}).encode()
            extra = f"Retry-After: {retry_after}\r\n" if retry_after is not None and status != 200 else ""
            writer.write(f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                         f"{extra}Connection: close\r\n\r\n".encode() + body)
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        with patch.object(settings, "litellm_url", f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1"), \
             patch.object(settings, "litellm_api_key", "synthetic-test-only"), \
             patch("app.retry.asyncio", SimpleNamespace(sleep=asyncio.sleep if real_sleep else no_delay,
                                                      timeout=asyncio.timeout)):
            yield requests
    finally:
        server.close()
        await server.wait_closed()


async def ask(engine, *stages):
    """Run an Ask question through the real QueryEngine.query, with each stage a model call made in turn."""
    async def stages_in_turn(question, conversation_history, mode):
        for stage in stages:
            result = await stage(engine)
        return result

    with patch.object(engine, "_query", stages_in_turn):
        return await engine.query("Synthetic question")


def generate(engine):
    return engine._llm_generate("Synthetic stage")


def helper_json(engine):
    return engine._llm_json("Synthetic stage")


class ModelCallLimitTests(unittest.IsolatedAsyncioTestCase):
    async def test_ask_to_a_silent_endpoint_times_out_at_the_configured_bound(self):
        from app.query import QueryEngine

        async with endpoint() as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.4):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with self.assertRaises(APITimeoutError):
                        await asyncio.wait_for(ask(engine, generate), 5)
                finally:
                    await engine.close()
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(requests), 1)

    async def test_ask_recovers_from_a_503_then_success_in_a_later_stage(self):
        from app.query import QueryEngine

        async with endpoint([200, 503, 200]) as requests:
            engine = QueryEngine()
            try:
                self.assertEqual(await ask(engine, generate, generate), "synthetic answer")
            finally:
                await engine.close()
        self.assertEqual(len(requests), 3)

    async def test_an_earlier_stage_uses_part_of_the_budget_and_a_later_stalled_stage_gets_the_rest(self):
        from app.query import QueryEngine

        async with endpoint([200, None], reply_delay=0.3) as requests:  # stage 1 answers after 0.3 s; stage 2 never does
            with patch.object(settings, "model_call_timeout_seconds", 0.6):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with self.assertRaises(APITimeoutError):
                        await asyncio.wait_for(ask(engine, generate, generate), 5)
                finally:
                    await engine.close()
        self.assertLess(time.monotonic() - started, 0.8)  # a fresh budget for stage 2 would end near 0.9
        self.assertEqual(len(requests), 2)

    async def test_ask_backoff_and_retries_share_the_one_deadline(self):
        from app.query import QueryEngine

        async with endpoint(503, real_sleep=True) as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.3):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with patch("app.retry.random.uniform", return_value=5.0):  # every backoff outlasts the deadline
                        with self.assertRaises(APITimeoutError):
                            await asyncio.wait_for(ask(engine, generate), 5)
                finally:
                    await engine.close()
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(requests), 1)

    async def test_ask_fallback_after_slow_retries_ends_at_the_original_deadline(self):
        from app.query import QueryEngine

        async with endpoint([429, 429, 429, 429, None], reply_delay=0.2) as requests:
            with patch.object(settings, "model_call_timeout_seconds", 1.0):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with self.assertRaises(APITimeoutError):
                        await asyncio.wait_for(ask(engine, generate), 5)
                finally:
                    await engine.close()
        self.assertEqual(len(requests), 5)  # four slow primary attempts, then a fallback that never answers
        self.assertLess(time.monotonic() - started, 1.3)  # a fresh deadline for the fallback would end near 1.8

    async def test_a_response_that_keeps_trickling_in_still_ends_the_ask_at_the_deadline(self):
        from app.query import QueryEngine

        async with endpoint("drip") as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.5):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with self.assertRaises(APITimeoutError):
                        await asyncio.wait_for(ask(engine, generate), 5)
                finally:
                    await engine.close()
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(requests), 1)

    async def test_a_deadline_during_the_corpus_read_leaves_no_model_override_behind(self):
        from app.query import QueryEngine, _REQUEST_MODEL

        async def never(*args):
            await asyncio.sleep(60)

        with patch.object(settings, "model_call_timeout_seconds", 0.2), \
             patch("app.query.get_corpus_generation_async", never):
            engine = QueryEngine()
            try:
                with self.assertRaises(APITimeoutError):
                    await engine.query("Synthetic question", model_override="synthetic-override")
            finally:
                await engine.close()
        self.assertIsNone(_REQUEST_MODEL.get())

    async def test_concurrent_asks_have_independent_deadlines(self):
        from app.query import QueryEngine

        async with endpoint() as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.5):
                engine = QueryEngine()

                async def timed_ask(delay):
                    await asyncio.sleep(delay)
                    started = time.monotonic()
                    with self.assertRaises(APITimeoutError):
                        await ask(engine, generate)
                    return time.monotonic() - started

                try:
                    first, second = await asyncio.wait_for(asyncio.gather(timed_ask(0), timed_ask(0.3)), 5)
                finally:
                    await engine.close()
        # The second question starts 0.3 s after the first, which ends at 0.5 s. It still gets its whole budget.
        self.assertGreater(second, 0.45)
        self.assertLess(second, 0.9)
        self.assertLess(first, 0.9)
        self.assertEqual(len(requests), 2)

    async def test_query_recovers_from_a_503_then_success(self):
        from app.query import QueryEngine

        async with endpoint([503, 200]) as requests:
            engine = QueryEngine()
            try:
                self.assertEqual(await engine._llm_generate("Synthetic question"), "synthetic answer")
            finally:
                await engine.close()
        self.assertEqual(len(requests), 2)

    async def test_query_stops_after_four_attempts_when_the_provider_keeps_failing(self):
        from openai import InternalServerError
        from app.query import QueryEngine

        async with endpoint(503) as requests:
            engine = QueryEngine()
            try:
                with self.assertRaises(InternalServerError):
                    await engine._llm_generate("Synthetic question")
            finally:
                await engine.close()
        self.assertEqual(len(requests), 4)

    async def test_query_retry_log_keeps_provider_text_out(self):
        from openai import InternalServerError
        from app.query import QueryEngine

        async with endpoint(503) as requests:
            engine = QueryEngine()
            try:
                with self.assertLogs("app.retry", "WARNING") as logged, self.assertRaises(InternalServerError):
                    await engine._llm_generate("Synthetic question")
            finally:
                await engine.close()
        self.assertEqual(len(logged.records), 3)
        self.assertNotIn("synthetic failure", "\n".join(logged.output))

    async def test_a_permanent_error_is_not_retried_even_if_its_text_mentions_a_timeout(self):
        from openai import BadRequestError
        from app.query import QueryEngine

        async with endpoint(400, message="Unsupported timeout parameter") as requests:
            engine = QueryEngine()
            try:
                with self.assertRaises(BadRequestError):
                    await engine._llm_generate("Synthetic question")
            finally:
                await engine.close()
        self.assertEqual(len(requests), 1)

    async def test_query_rate_limit_fallback_runs_after_the_retries_inside_the_deadline(self):
        from app.query import QueryEngine

        async with endpoint([429, 429, 429, 429, 200]) as requests:
            with patch.object(settings, "gemini_model", "synthetic-primary"), \
                 patch.object(settings, "fallback_model", "synthetic-fallback"):
                engine = QueryEngine()
                try:
                    self.assertEqual(await engine._llm_generate("Synthetic question"), "synthetic answer")
                finally:
                    await engine.close()
        self.assertEqual(requests.models, ["synthetic-primary"] * 4 + ["synthetic-fallback"])

    async def test_a_retry_after_header_sets_the_wait_before_the_next_attempt(self):
        from app.query import QueryEngine

        async with endpoint([503, 200], retry_after=4) as requests:
            engine = QueryEngine()
            try:
                self.assertEqual(await engine._llm_generate("Synthetic question"), "synthetic answer")
            finally:
                await engine.close()
        self.assertEqual(requests.sleeps, [4.0])

    async def test_a_retry_after_http_date_sets_the_wait_before_the_next_attempt(self):
        from email.utils import formatdate
        from app.query import QueryEngine

        later = time.time() + 30
        for label, header in (("imf-fixdate", formatdate(later, usegmt=True)),
                              ("asctime", time.strftime("%a %b %d %H:%M:%S %Y", time.gmtime(later)))):
            with self.subTest(form=label):
                async with endpoint([503, 200], retry_after=header) as requests:
                    engine = QueryEngine()
                    try:
                        self.assertEqual(await engine._llm_generate("Synthetic question"), "synthetic answer")
                    finally:
                        await engine.close()
                self.assertEqual(len(requests.sleeps), 1)
                self.assertTrue(25 < requests.sleeps[0] <= 30, requests.sleeps)

    async def test_health_check_retries_a_503_then_reports_litellm_healthy(self):
        from app import main

        async with endpoint([503, 200]) as requests:
            health = await asyncio.wait_for(main.health(), 30)
        self.assertEqual(health["components"]["litellm"], {"status": "healthy"})
        self.assertEqual(len(requests), 2)

    async def test_query_retries_a_408_then_succeeds(self):
        from app.query import QueryEngine

        async with endpoint([408, 200]) as requests:
            engine = QueryEngine()
            try:
                self.assertEqual(await engine._llm_generate("Synthetic question"), "synthetic answer")
            finally:
                await engine.close()
        self.assertEqual(len(requests), 2)

    async def test_query_json_helper_retries_a_503_then_succeeds(self):
        from app.query import QueryEngine

        body = json.dumps({"entities": []})
        completion = {**COMPLETION, "choices": [{**COMPLETION["choices"][0],
                                                 "message": {"role": "assistant", "content": body}}]}
        async with endpoint([503, 200]) as requests:
            with patch.dict(COMPLETION, completion):
                engine = QueryEngine()
                try:
                    self.assertEqual(await engine._llm_json("Synthetic helper"), {"entities": []})
                finally:
                    await engine.close()
        self.assertEqual(len(requests), 2)

    async def test_embedding_endpoint_that_always_fails_receives_four_attempts(self):
        from app.embeddings import EmbeddingsStore

        async with endpoint(503) as requests:
            store = EmbeddingsStore()
            try:
                self.assertEqual(await store.generate_embedding("Synthetic text"), [])
            finally:
                await store.close()
        self.assertEqual(len(requests), 4)

    async def test_strict_embedding_makes_four_attempts_then_reports_search_unavailable(self):
        from app.embeddings import EmbeddingsStore, SearchUnavailable

        async with endpoint(503) as requests:
            store = EmbeddingsStore()
            try:
                with self.assertLogs("app.retry", "WARNING") as logged:
                    with self.assertRaises(SearchUnavailable):
                        await store.generate_embedding("Synthetic text", strict=True)
            finally:
                await store.close()
        self.assertEqual(len(requests), 4)
        self.assertLessEqual(sum(requests.sleeps), 3 * 4.0)
        self.assertEqual(len(logged.records), 3)
        self.assertNotIn("synthetic failure", "\n".join(logged.output))

    async def test_classifier_keeps_its_fallback_after_four_attempts(self):
        from app.classifier import DocumentClassifier

        async with endpoint(503) as requests:
            classifier = DocumentClassifier()
            try:
                result = await classifier.classify("Synthetic title", "Synthetic content")
            finally:
                await classifier.close()
        self.assertEqual(result, {"doc_type": "personal", "confidence": 0.0})
        self.assertEqual(len(requests), 4)

    async def test_classifier_does_not_retry_a_permanent_failure(self):
        from app.classifier import DocumentClassifier

        async with endpoint(400) as requests:
            classifier = DocumentClassifier()
            try:
                result = await classifier.classify("Synthetic title", "Synthetic content")
            finally:
                await classifier.close()
        self.assertEqual(result, {"doc_type": "personal", "confidence": 0.0})
        self.assertEqual(len(requests), 1)

    async def test_summary_returns_empty_after_four_attempts(self):
        from app.pipeline import _generate_document_summary

        async with endpoint(503) as requests:
            summary = await _generate_document_summary(1, "Synthetic title", "personal", "Synthetic content", {})
        self.assertEqual(summary, "")
        self.assertEqual(len(requests), 4)

    async def test_summary_stalls_end_at_the_configured_bound(self):
        from app.pipeline import _generate_document_summary

        async with endpoint() as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.2):
                started = time.monotonic()
                summary = await asyncio.wait_for(
                    _generate_document_summary(1, "Synthetic title", "personal", "Synthetic content", {}), 10)
        self.assertEqual(summary, "")
        self.assertLess(time.monotonic() - started, 4 * 0.2 + 2)
        self.assertEqual(len(requests), 4)


if __name__ == "__main__":
    unittest.main()
