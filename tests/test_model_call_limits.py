"""Model calls end within a deadline and make a bounded number of attempts.

Each test talks to a synthetic local endpoint through the real OpenAI client."""
import asyncio
import json
import time
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from openai import APITimeoutError

from tests.runtime import configure_test_environment

configure_test_environment()

from app.config import settings


class Calls(list):
    """Request lines the endpoint received, and the backoff delays the retry helper asked for."""
    sleeps: list


@asynccontextmanager
async def endpoint(status=None):
    """A local endpoint. status=None accepts requests and never answers; "drip" answers one byte at a time
    for ever; otherwise it replies with that status."""
    requests = Calls()
    requests.sleeps = []

    async def no_delay(seconds):
        requests.sleeps.append(seconds)

    async def handle(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            length = next((int(line.split(b":")[1]) for line in head.split(b"\r\n")
                           if line.lower().startswith(b"content-length")), 0)
            await reader.readexactly(length)
            requests.append(head.split(b"\r\n")[0])
            if status is None:
                await reader.read()  # hold the connection open without answering
                return
            if status == "drip":
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n")
                while True:
                    writer.write(b" ")
                    await writer.drain()
                    await asyncio.sleep(0.05)
            body = json.dumps({"error": {"message": "synthetic failure"}}).encode()
            writer.write(f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                         "Connection: close\r\n\r\n".encode() + body)
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        with patch.object(settings, "litellm_url", f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1"), \
             patch.object(settings, "litellm_api_key", "synthetic-test-only"), \
             patch("app.retry.asyncio", SimpleNamespace(sleep=no_delay, timeout=asyncio.timeout)):  # no real backoff delay
            yield requests
    finally:
        server.close()
        await server.wait_closed()


class ModelCallLimitTests(unittest.IsolatedAsyncioTestCase):
    async def test_query_call_to_a_silent_endpoint_times_out_at_the_configured_bound(self):
        from app.query import QueryEngine

        async with endpoint() as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.4):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with self.assertRaises(APITimeoutError):
                        await asyncio.wait_for(engine._llm_generate("Synthetic question"), 5)
                finally:
                    await engine.close()
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(requests), 1)

    async def test_a_response_that_keeps_trickling_in_still_ends_at_the_deadline(self):
        from app.query import QueryEngine

        async with endpoint("drip") as requests:
            with patch.object(settings, "model_call_timeout_seconds", 0.5):
                engine = QueryEngine()
                started = time.monotonic()
                try:
                    with self.assertRaises(APITimeoutError):
                        await asyncio.wait_for(engine._llm_generate("Synthetic question"), 5)
                finally:
                    await engine.close()
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(requests), 1)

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
