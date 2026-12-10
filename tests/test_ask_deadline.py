"""An Ask question ends at its budget through both entry points, whatever its progress and cache writes do.

Each test drives the real endpoints and the real QueryEngine.query against a local model endpoint.
The conversation store is replaced by recording stand-ins, so no datastore is needed."""
import asyncio
import contextlib
import gc
import json
import time
import unittest
import uuid
from unittest.mock import AsyncMock, patch

import httpx

from tests.runtime import configure_test_environment

configure_test_environment()

from app import conversations, main, query as query_module
from app.config import settings
from tests.test_model_call_limits import endpoint, generate

BUDGET = 0.4
FIRST_STEP = "Retrieving source evidence and auditing the complete answer…"


class AskDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.steps = []
        self.step_release = asyncio.Event()
        self.step_delay = 0

        async def set_step(attempt_id, step):
            self.steps.append(step)
            await asyncio.sleep(self.step_delay)
            await self.step_release.wait()

        self.fail_attempt = AsyncMock()
        for name, value in dict(
                conversation_exists=AsyncMock(return_value=True), start_attempt=AsyncMock(return_value={"history": []}),
                get_conversation_history=AsyncMock(return_value=[]), set_attempt_step=set_step,
                fail_attempt=self.fail_attempt, complete_attempt=AsyncMock(), add_message=AsyncMock()).items():
            self.stack.enter_context(patch.object(conversations, name, value))
        self.stack.enter_context(patch.object(settings, "model_call_timeout_seconds", BUDGET))

    async def entry(self, path, engine):
        self.stack.enter_context(patch.object(main, "query_engine", engine))
        conv_id = str(uuid.uuid4())
        body = {"question": "Synthetic question", "conversation_id": conv_id, "mode": "strict",
                "submission_id": str(uuid.uuid4())}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://synthetic.local",
                                     timeout=10) as client:
            started = time.monotonic()
            response = await asyncio.wait_for(client.post(path, json=body), 8)  # a regression fails here, not by hanging
            elapsed = time.monotonic() - started
        for worker in list(main._background_workers):
            await asyncio.wait_for(worker, 5)
        return response, elapsed

    def engine_with_model_stages(self, *stages):
        engine = query_module.QueryEngine()

        async def stages_in_turn(question, conversation_history, mode):
            for stage in stages:
                await stage(engine)
            return {"answer": "synthetic answer", "sources": []}

        self.stack.enter_context(patch.object(engine, "_query", stages_in_turn))
        return engine

    def engine_with_cache(self, *, valid, cache_set):
        """The real _query tail: a fresh candidate is written to the cache, checked, and evicted if rejected."""
        engine = query_module.QueryEngine()

        @contextlib.asynccontextmanager
        async def no_scope():
            yield

        for target, value in {
                "cache_get": AsyncMock(return_value=None), "cache_set": cache_set, "source_dates": AsyncMock(return_value={}),
                "query_embedding_scope": no_scope}.items():
            self.stack.enter_context(patch.object(query_module, target, value))
        self.stack.enter_context(patch.object(engine, "_cacheable_answer", lambda answer, *args, **kwargs: answer is not None))
        self.stack.enter_context(patch.object(engine, "_fresh_query", AsyncMock(
            return_value={"answer": "synthetic answer", "sources": []})))
        self.stack.enter_context(patch.object(engine, "_check_delivery_snapshot", AsyncMock(return_value=valid)))
        return engine

    async def finish_background_cache_work(self):
        await asyncio.wait_for(asyncio.gather(*query_module._cache_work), 5)

    def assert_failed_attempt(self):
        self.fail_attempt.assert_awaited_once()
        self.assertEqual(self.fail_attempt.await_args.args[1], main.QUERY_FAILED)

    async def test_query_endpoint_ends_a_silent_provider_at_the_budget_and_fails_the_attempt(self):
        async with endpoint() as requests:
            response, elapsed = await self.entry("/query", self.engine_with_model_stages(generate))
        self.assertEqual(response.status_code, 500)
        self.assertLess(elapsed, 1.5)
        self.assert_failed_attempt()

    async def test_stream_endpoint_ends_a_silent_provider_at_the_budget_even_when_the_progress_write_never_returns(self):
        async with endpoint() as requests:
            response, elapsed = await self.entry("/query/stream", self.engine_with_model_stages(generate))
        self.assertIn('"type": "error"', response.text)
        self.assertNotIn('"type": "complete"', response.text)
        self.assertLess(elapsed, 1.5)  # the first progress write is still pending; the failure report did not wait for it
        self.assertEqual(self.steps[:1], [FIRST_STEP])
        self.assert_failed_attempt()

    async def test_a_slow_progress_write_does_not_turn_an_expired_question_into_success(self):
        self.step_delay = 2
        async with endpoint(200, reply_delay=BUDGET + 0.3) as requests:  # the model answers after the budget
            response, elapsed = await self.entry("/query/stream", self.engine_with_model_stages(generate))
        self.assertIn('"type": "error"', response.text)
        self.assertNotIn("synthetic answer", response.text)
        self.assertLess(elapsed, 1.5)
        self.assert_failed_attempt()

    async def test_a_slow_progress_write_does_not_delay_a_question_that_finishes_in_time(self):
        self.step_delay = 2
        async with endpoint(200) as requests:
            engine = self.engine_with_model_stages(generate)
            with patch.object(engine, "_query", AsyncMock(return_value={
                    "answer": "synthetic answer", "sources": [], "finalization": {"state": "complete"}})):
                response, elapsed = await self.entry("/query/stream", engine)
        self.assertIn('"type": "complete"', response.text)
        self.assertLess(elapsed, 1.5)
        self.fail_attempt.assert_not_awaited()

    async def test_a_pending_cache_write_does_not_postpone_the_timeout_and_the_candidate_is_evicted_after_it_lands(self):
        for path in ("/query", "/query/stream"):
            with self.subTest(path=path):
                self.fail_attempt.reset_mock()
                landed, calls = asyncio.Event(), []

                async def cache_set(cache, key, value, ttl=None):
                    calls.append("evict" if value is None else "write")
                    if value is not None:
                        await landed.wait()

                with contextlib.ExitStack() as local:
                    engine = self.engine_with_cache(valid=True, cache_set=cache_set)
                    response, elapsed = await self.entry(path, engine)
                    self.assertGreaterEqual(response.status_code if path == "/query" else 500, 500)
                    if path == "/query/stream":
                        self.assertIn('"type": "error"', response.text)
                    self.assertLess(elapsed, 1.5)
                    self.assertEqual(calls, ["write"])  # the write has not landed and the question already failed
                    self.assert_failed_attempt()
                    landed.set()
                    await self.finish_background_cache_work()
                    self.assertEqual(calls, ["write", "evict"])  # the unvalidated candidate does not stay cached

    async def test_a_pending_cache_eviction_does_not_turn_an_expired_question_into_success(self):
        for path in ("/query", "/query/stream"):
            with self.subTest(path=path):
                self.fail_attempt.reset_mock()
                evicted, calls = asyncio.Event(), []

                async def cache_set(cache, key, value, ttl=None):
                    calls.append("evict" if value is None else "write")
                    if value is None:
                        await evicted.wait()

                engine = self.engine_with_cache(valid=False, cache_set=cache_set)  # the snapshot check rejects the answer
                response, elapsed = await self.entry(path, engine)
                if path == "/query":
                    self.assertEqual(response.status_code, 500)
                else:
                    self.assertIn('"type": "error"', response.text)
                    self.assertNotIn('"type": "complete"', response.text)
                self.assertLess(elapsed, 1.5)
                self.assertEqual(calls, ["write", "evict"])
                self.assert_failed_attempt()
                evicted.set()
                await self.finish_background_cache_work()

    async def test_a_stalled_progress_write_cannot_hold_the_connection_the_failure_update_needs(self):
        pool, recorded = asyncio.Semaphore(1), []  # one connection, as in a busy pool

        async def set_step(attempt_id, step):
            async with pool:
                await asyncio.Event().wait()

        async def fail_attempt(attempt_id, error, state="failed"):
            async with pool:
                recorded.append((error, state))

        self.stack.enter_context(patch.object(conversations, "set_attempt_step", set_step))
        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        async with endpoint() as requests:
            response, elapsed = await self.entry("/query/stream", self.engine_with_model_stages(generate))
        self.assertIn('"type": "error"', response.text)
        self.assertLess(elapsed, 1.5)
        self.assertEqual(recorded, [(main.QUERY_FAILED, "failed")])

    async def test_the_error_event_reaches_the_reader_while_a_cancelled_progress_write_still_holds_the_connection(self):
        pool, cleanup_done, recorded = asyncio.Semaphore(1), asyncio.Event(), []  # one connection, as in a busy pool
        saving, save_release = asyncio.Event(), asyncio.Event()

        async def set_step(attempt_id, step):
            async with pool:
                try:
                    await asyncio.Event().wait()
                finally:
                    await cleanup_done.wait()  # a slow cancellation cleanup: the connection comes back late

        async def fail_attempt(attempt_id, error, state="failed"):
            async with pool:
                saving.set()
                await save_release.wait()
                recorded.append((error, state))

        self.stack.enter_context(patch.object(conversations, "set_attempt_step", set_step))
        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        async with endpoint():
            self.stack.enter_context(patch.object(main, "query_engine", self.engine_with_model_stages(generate)))
            request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                        submission_id=uuid.uuid4())
            response = await main.query_stream(request)
            events, started = response.body_iterator, time.monotonic()

            async def until_error():
                async for chunk in events:
                    if '"type": "error"' in (chunk.decode() if isinstance(chunk, bytes) else chunk):
                        return time.monotonic() - started

            elapsed = await asyncio.wait_for(until_error(), 3)
            self.assertLess(elapsed, BUDGET + 0.4)  # the cleanup is still blocked: the reader did not wait for it
            self.assertEqual(recorded, [])  # and the failure is not saved yet
            cleanup_done.set()
            await asyncio.wait_for(saving.wait(), 3)

            async def rest_of_stream():
                async for _ in events:
                    pass

            rest = asyncio.create_task(rest_of_stream())
            await asyncio.sleep(0.2)
            self.assertFalse(rest.done())  # the stream stays open while the failure is being saved
            save_release.set()
            await asyncio.wait_for(rest, 3)  # and ends once it is saved
            for worker in list(main._background_workers):
                await asyncio.wait_for(worker, 5)
        self.assertEqual(recorded, [(main.QUERY_FAILED, "failed")])  # saved after the cleanup, as the Ask page expects

    @contextlib.asynccontextmanager
    async def lifespan_with_a_slow_paperless_read(self, events, reads, paperless):
        """The app's real lifespan, with the shared Paperless client and a read that stays pending."""
        real_aclose = paperless.aclose

        async def aclose():
            events.append(("close", all(read.done() for read in reads)))
            await real_aclose()

        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(main, "_tasks", {}))
            stack.enter_context(patch.object(main, "_auto_sync_loop", AsyncMock()))
            stack.enter_context(patch.object(main, "_entity_steward_loop", AsyncMock()))
            for dependency in (main.graph_store, main.embeddings_store, main.conversations):
                stack.enter_context(patch.object(dependency, "init", AsyncMock()))
                stack.enter_context(patch.object(dependency, "close", AsyncMock()))
            for dependency in (main.extractor, main.classifier, main.strands_orchestrator):
                stack.enter_context(patch.object(dependency, "close", AsyncMock()))
            stack.enter_context(patch.object(main, "paperless_client", paperless))
            stack.enter_context(patch.object(paperless, "aclose", aclose))
            async with main.lifespan(main.app):
                yield

    def slow_paperless(self):
        from app.paperless import PaperlessClient

        paperless = PaperlessClient()
        paperless.RETRY_BACKOFF_SECONDS = 60  # a read sits in its retry wait until it is cancelled
        paperless._client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(503)))
        return paperless

    def stream_suspended_at_its_last_yield(self, paperless, events, reads, cleanup_gate=None):
        """Like QueryEngine.query_stream: a task reads Paperless; the generator yields the answer and is drained at the end."""
        async def stream(*args, **kwargs):
            read = asyncio.create_task(paperless.get_document(7))
            reads.append(read)
            try:
                yield {"type": "status", "message": "Searching"}
                yield {"type": "complete", "answer": "synthetic answer", "finalization": {"state": "complete"}, "sources": []}
            finally:
                if cleanup_gate is not None:
                    await cleanup_gate.wait()
                await asyncio.sleep(0.05)  # cleanup that takes a moment, as a real drain can
                read.cancel()
                await asyncio.gather(read, return_exceptions=True)
                events.append("stream drained")

        self.stack.enter_context(patch.object(main.query_engine, "query_stream", stream))

    def paperless_reading_engine(self, events, reads, cleanup_gate=None):
        """A real QueryEngine whose question waits on a Paperless read and drains it slowly when it ends.
        With a cleanup gate, the drain of the cancelled read is held until the gate opens."""
        paperless = self.slow_paperless()
        engine = query_module.QueryEngine()

        async def read_and_wait(question, conversation_history, mode):
            read = asyncio.create_task(paperless.get_document(7))
            reads.append(read)
            try:
                await read
            finally:
                if cleanup_gate is not None:
                    await cleanup_gate.wait()
                await asyncio.sleep(0.05)  # cleanup that takes a moment, as a real drain can
                read.cancel()
                await asyncio.gather(read, return_exceptions=True)
                events.append("stream drained")

        self.stack.enter_context(patch.object(engine, "_query", read_and_wait))
        self.stack.enter_context(patch.object(main, "query_engine", engine))
        return paperless

    async def test_a_deadline_with_a_pending_paperless_read_ends_the_stream_before_the_shared_client_closes(self):
        events, reads = [], []
        paperless = self.paperless_reading_engine(events, reads)
        request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                    submission_id=uuid.uuid4())
        async with self.lifespan_with_a_slow_paperless_read(events, reads, paperless):
            response = await main.query_stream(request)
            started, seen = time.monotonic(), []

            async def until_error():
                async for chunk in response.body_iterator:
                    seen.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
                    if '"type": "error"' in seen[-1]:
                        return time.monotonic() - started

            elapsed = await asyncio.wait_for(until_error(), 3)  # the step write never returns, and the error still arrives
            self.assertLess(elapsed, BUDGET + 0.4)
            async for _ in response.body_iterator:  # the worker has finished when its stream ends
                pass
        self.assertEqual(events, ["stream drained", ("close", True)])
        self.assertEqual(sum('"type": "error"' in chunk for chunk in seen), 1)
        self.assert_failed_attempt()  # exactly one failure saved
        self.assertTrue(paperless._client is None)

    async def test_the_timeout_error_does_not_wait_for_a_held_paperless_read_cleanup_but_shutdown_does(self):
        events, reads, cleanup_gate = [], [], asyncio.Event()
        paperless = self.paperless_reading_engine(events, reads, cleanup_gate)
        request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                    submission_id=uuid.uuid4())
        seen = []
        async with self.lifespan_with_a_slow_paperless_read(events, reads, paperless):
            response = await main.query_stream(request)
            started = time.monotonic()

            async def until_error():
                async for chunk in response.body_iterator:
                    seen.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
                    if '"type": "error"' in seen[-1]:
                        return time.monotonic() - started

            try:
                # Nothing opens the gate until the error has arrived, so an error that waited for the cleanup
                # would never come.
                elapsed = await asyncio.wait_for(until_error(), BUDGET + 2)
                self.assertLess(elapsed, BUDGET + 0.4)
                self.assertEqual(events, [])  # the cancelled question's cleanup is still held
            finally:
                asyncio.get_running_loop().call_later(0.2, cleanup_gate.set)
            # Leaving the lifespan now cancels the worker, which is still joining the held cleanup.
        self.assertEqual(events, ["stream drained", ("close", True)])
        async for chunk in response.body_iterator:  # the rest of the stream, up to its end
            seen.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
        types = [json.loads(chunk[len("data: "):])["type"] for chunk in seen if chunk.startswith("data: ")]
        self.assertEqual(types[-1], "error")
        self.assertEqual(types.count("error"), 1)  # no second error, and no later complete event
        self.assertNotIn("complete", types)
        self.assert_failed_attempt()  # exactly one failure saved
        self.assertTrue(paperless._client is None)

    async def test_post_query_answers_at_the_deadline_while_a_held_paperless_cleanup_finishes_and_shutdown_waits(self):
        events, reads, cleanup_gate = [], [], asyncio.Event()
        paperless = self.paperless_reading_engine(events, reads, cleanup_gate)
        body = {"question": "Synthetic question", "conversation_id": str(uuid.uuid4()), "mode": "strict",
                "submission_id": str(uuid.uuid4())}
        async with self.lifespan_with_a_slow_paperless_read(events, reads, paperless):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                         base_url="http://synthetic.local", timeout=10) as client:
                started = time.monotonic()
                request = asyncio.ensure_future(client.post("/query", json=body))
                try:
                    # Nothing opens the gate before the response, so a response that waited for the cleanup never comes.
                    response = await asyncio.wait_for(asyncio.shield(request), BUDGET + 2)
                    elapsed = time.monotonic() - started
                    self.assertEqual(response.status_code, 500)
                    self.assertEqual(response.json(), {"detail": main.QUERY_FAILED})
                    self.assertLess(elapsed, BUDGET + 0.4)
                    self.assertEqual(events, [])  # the cancelled read's cleanup is still held
                    self.assert_failed_attempt()  # one failure, saved before the response
                finally:
                    asyncio.get_running_loop().call_later(0.2, cleanup_gate.set)
                    await asyncio.gather(request, return_exceptions=True)  # a response that waited ends here, not by hanging
            # Leaving the lifespan now cancels the worker, which is still joining the held cleanup.
        self.assertEqual(events, ["stream drained", ("close", True)])
        self.assert_failed_attempt()  # still exactly one failure
        self.assertTrue(paperless._client is None)

    async def test_a_second_cancel_while_the_stream_joins_its_question_does_not_cut_the_cleanup_short(self):
        cleanup_gate, cleaned = asyncio.Event(), []

        async def question(*args, **kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                await cleanup_gate.wait()  # the cancelled question's cleanup is held
                cleaned.append("cleaned")

        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "query", question))

        async def consume():
            async for _ in engine.query_stream("Synthetic question"):
                pass

        consumer = asyncio.create_task(consume())
        await asyncio.sleep(0.05)  # the question runs and the stream waits for it
        consumer.cancel()  # the first cancel lands inside the stream
        await asyncio.sleep(0.05)
        consumer.cancel()  # a second one while the stream joins the question
        await asyncio.sleep(0.05)
        self.assertFalse(consumer.done())  # still joining
        cleanup_gate.set()
        await asyncio.gather(consumer, return_exceptions=True)
        self.assertEqual(cleaned, ["cleaned"])

    async def test_a_worker_cancelled_before_its_first_step_does_not_leave_post_query_waiting(self):
        handler = asyncio.create_task(main.query(main.QueryRequest(question="Synthetic question")))
        await asyncio.sleep(0)  # the handler has started its worker, which has not run yet
        next(iter(main._background_workers)).cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(handler, 2)

    async def test_an_abandoned_post_query_outcome_leaves_no_unretrieved_exception(self):
        saving, save_gate, reported = asyncio.Event(), asyncio.Event(), []

        async def fail_attempt(attempt_id, error, state="failed"):
            saving.set()
            await save_gate.wait()

        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "_query", AsyncMock(side_effect=RuntimeError("Synthetic failure"))))
        self.stack.enter_context(patch.object(main, "query_engine", engine))
        body = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                 submission_id=uuid.uuid4())
        loop = asyncio.get_running_loop()
        previous = loop.get_exception_handler()
        loop.set_exception_handler(lambda _loop, context: reported.append(context.get("message")))
        try:
            with self.assertLogs("app.main", "ERROR"):
                handler = asyncio.create_task(main.query(body))
                await asyncio.wait_for(saving.wait(), 3)
            self.assertTrue(handler.cancel())  # the request is dropped while the failure is being saved
            await asyncio.sleep(0.05)
            save_gate.set()
            self.assertIsInstance((await asyncio.gather(handler, return_exceptions=True))[0], asyncio.CancelledError)
            for worker in list(main._background_workers):
                await asyncio.wait_for(worker, 3)
            gc.collect()
            await asyncio.sleep(0)
        finally:
            loop.set_exception_handler(previous)
        self.assertEqual(reported, [])

    async def test_post_query_answers_at_the_deadline_while_the_failure_save_and_the_cleanup_are_both_held(self):
        events, reads, cleanup_gate = [], [], asyncio.Event()
        saving, save_gate, recorded = asyncio.Event(), asyncio.Event(), []

        async def fail_attempt(attempt_id, error, state="failed"):
            saving.set()
            await save_gate.wait()  # the datastore is slow: the save has begun and has not finished
            recorded.append((error, state))

        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        paperless = self.paperless_reading_engine(events, reads, cleanup_gate)
        body = {"question": "Synthetic question", "conversation_id": str(uuid.uuid4()), "mode": "strict",
                "submission_id": str(uuid.uuid4())}
        async with self.lifespan_with_a_slow_paperless_read(events, reads, paperless):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                         base_url="http://synthetic.local", timeout=10) as client:
                started = time.monotonic()
                request = asyncio.ensure_future(client.post("/query", json=body))
                try:
                    response = await asyncio.wait_for(asyncio.shield(request), BUDGET + 2)
                    elapsed = time.monotonic() - started
                    self.assertEqual(response.status_code, 500)
                    self.assertEqual(response.json(), {"detail": main.QUERY_FAILED})
                    self.assertLess(elapsed, BUDGET + 0.4)
                    self.assertTrue(saving.is_set())  # the save has begun
                    self.assertEqual(recorded, [])  # and nothing is recorded yet
                    self.assertEqual(events, [])  # the cancelled read's cleanup is still held too
                finally:
                    save_gate.set()
                    asyncio.get_running_loop().call_later(0.2, cleanup_gate.set)
                    await asyncio.gather(request, return_exceptions=True)
            # Leaving the lifespan now cancels the worker, which still owns the cleanup.
        self.assertEqual(recorded, [(main.QUERY_FAILED, "failed")])  # exactly one failure
        self.assertEqual(events, ["stream drained", ("close", True)])
        self.assertTrue(paperless._client is None)

    async def test_post_query_answers_the_deadline_while_the_save_is_held_when_the_work_cancels_promptly(self):
        saving, save_gate, recorded = asyncio.Event(), asyncio.Event(), []

        async def fail_attempt(attempt_id, error, state="failed"):
            saving.set()
            await save_gate.wait()
            recorded.append((error, state))

        async def waits_for_ever(question, conversation_history, mode):
            await asyncio.Event().wait()  # cancels at once, so the question's own deadline error arrives first

        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "_query", waits_for_ever))
        self.stack.enter_context(patch.object(main, "query_engine", engine))
        body = {"question": "Synthetic question", "conversation_id": str(uuid.uuid4()), "mode": "strict",
                "submission_id": str(uuid.uuid4())}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://synthetic.local",
                                     timeout=10) as client:
            started = time.monotonic()
            request = asyncio.ensure_future(client.post("/query", json=body))
            try:
                response = await asyncio.wait_for(asyncio.shield(request), BUDGET + 2)
                self.assertLess(time.monotonic() - started, BUDGET + 0.4)
                self.assertEqual(response.status_code, 500)
                self.assertEqual(recorded, [])  # the save is held and the response is already out
            finally:
                save_gate.set()
                await asyncio.gather(request, return_exceptions=True)
            for worker in list(main._background_workers):
                await asyncio.wait_for(worker, 3)
        self.assertEqual(recorded, [(main.QUERY_FAILED, "failed")])  # exactly one failure

    async def test_an_error_during_or_after_the_deadline_is_the_deadlines_failure_but_an_early_error_is_not(self):
        from app.retry import QuestionDeadlineExceeded

        async def fails_while_cancelled(question, conversation_history, mode):
            try:
                await asyncio.Event().wait()
            finally:
                raise RuntimeError("Synthetic failure while the deadline cancels the work")

        async def fails_after_the_deadline(question, conversation_history, mode):
            time.sleep(BUDGET + 0.15)  # the loop is busy past the deadline, then the question fails on its own
            raise ValueError("Synthetic empty model reply")

        async def fails_early(question, conversation_history, mode):
            raise RuntimeError("Synthetic early failure")

        for name, question, expected in (("while cancelled", fails_while_cancelled, QuestionDeadlineExceeded),
                                          ("after the deadline", fails_after_the_deadline, QuestionDeadlineExceeded),
                                          ("early", fails_early, RuntimeError)):
            with self.subTest(failure=name):
                engine = query_module.QueryEngine()
                with patch.object(engine, "_query", question):
                    with self.assertRaises(expected) as caught:
                        await engine.query("Synthetic question")
                self.assertIs(type(caught.exception), expected)

    async def test_post_query_saves_an_ordinary_failure_before_it_answers(self):
        saving, save_gate, recorded = asyncio.Event(), asyncio.Event(), []

        async def fail_attempt(attempt_id, error, state="failed"):
            saving.set()
            await save_gate.wait()
            recorded.append((error, state))

        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "_query", AsyncMock(side_effect=RuntimeError("Synthetic failure"))))
        self.stack.enter_context(patch.object(main, "query_engine", engine))
        body = {"question": "Synthetic question", "conversation_id": str(uuid.uuid4()), "mode": "strict",
                "submission_id": str(uuid.uuid4())}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://synthetic.local",
                                     timeout=10) as client:
            with self.assertLogs("app.main", "ERROR"):
                request = asyncio.ensure_future(client.post("/query", json=body))
                try:
                    await asyncio.wait_for(saving.wait(), 3)
                    done, _ = await asyncio.wait({request}, timeout=0.3)
                    # The failure is not saved yet, so a retry could still meet its running attempt: no 500 until it is.
                    self.assertEqual(done, set())
                finally:
                    save_gate.set()
                response = await asyncio.wait_for(request, 3)
        self.assertEqual(response.status_code, 500)
        self.assertEqual(recorded, [(main.QUERY_FAILED, "failed")])

    async def test_post_query_returns_the_answer_of_a_question_that_finishes_in_time(self):
        engine = query_module.QueryEngine()
        payload = {"answer": "synthetic answer", "sources": [], "finalization": {"state": "complete"}}
        self.stack.enter_context(patch.object(engine, "_query", AsyncMock(return_value=payload)))
        self.stack.enter_context(patch.object(main, "query_engine", engine))
        body = {"question": "Synthetic question", "conversation_id": str(uuid.uuid4()), "mode": "strict",
                "submission_id": str(uuid.uuid4())}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://synthetic.local",
                                     timeout=10) as client:
            response = await client.post("/query", json=body)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["answer"], "synthetic answer")
        self.assertNotIn("type", response.json())  # the stream's event marker is not part of the answer
        self.fail_attempt.assert_not_awaited()
        conversations.complete_attempt.assert_awaited_once()

    async def test_shutdown_with_a_pending_paperless_read_and_a_blocked_progress_write_drains_before_the_client_closes(self):
        events, reads = [], []
        paperless = self.paperless_reading_engine(events, reads)
        request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                    submission_id=uuid.uuid4())
        with patch.object(settings, "model_call_timeout_seconds", 120):  # no deadline: shutdown is what cancels
            async with self.lifespan_with_a_slow_paperless_read(events, reads, paperless):
                await main.query_stream(request)
                async with asyncio.timeout(2):
                    while not reads or not self.steps:
                        await asyncio.sleep(0)
                await asyncio.sleep(0.05)  # the progress write is blocked and the read is pending
        self.assertEqual(events, ["stream drained", ("close", True)])
        self.fail_attempt.assert_awaited_once()
        self.assertEqual(self.fail_attempt.await_args.args[1:], (None, "interrupted"))
        self.assertTrue(paperless._client is None)

    async def test_shutdown_while_the_worker_saves_an_answer_drains_the_stream_before_the_client_closes(self):
        events, reads, saving, hold = [], [], asyncio.Event(), asyncio.Event()
        paperless = self.slow_paperless()
        self.stream_suspended_at_its_last_yield(paperless, events, reads)

        async def complete_attempt(*args, **kwargs):
            saving.set()
            await hold.wait()  # the worker is outside the generator, which is suspended at its last yield

        self.stack.enter_context(patch.object(conversations, "complete_attempt", complete_attempt))
        request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                    submission_id=uuid.uuid4())
        async with self.lifespan_with_a_slow_paperless_read(events, reads, paperless):
            await main.query_stream(request)
            await asyncio.wait_for(saving.wait(), 3)
        self.assertEqual(events, ["stream drained", ("close", True)])  # fails without the generator's aclose
        self.assertTrue(paperless._client is None)

    async def test_a_second_cancel_during_the_stream_cleanup_still_waits_for_it(self):
        events, reads, saving, hold, cleanup_gate = [], [], asyncio.Event(), asyncio.Event(), asyncio.Event()
        paperless = self.slow_paperless()
        self.stream_suspended_at_its_last_yield(paperless, events, reads, cleanup_gate)

        async def complete_attempt(*args, **kwargs):
            saving.set()
            await hold.wait()

        self.stack.enter_context(patch.object(conversations, "complete_attempt", complete_attempt))
        request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                    submission_id=uuid.uuid4())
        try:
            await main.query_stream(request)
            await asyncio.wait_for(saving.wait(), 3)
            worker = next(iter(main._background_workers))
            worker.cancel()
            await asyncio.sleep(0.05)  # the worker is now finalizing the stream, which waits on its cleanup gate
            worker.cancel()
            await asyncio.sleep(0.05)
            self.assertFalse(worker.done())  # the second cancel did not cut the cleanup short
            cleanup_gate.set()
            await asyncio.wait_for(asyncio.gather(worker, return_exceptions=True), 3)
            self.assertEqual(events, ["stream drained"])
        finally:
            cleanup_gate.set()
            for read in reads:
                read.cancel()
            await paperless.aclose()

    async def test_shutdown_during_the_failure_save_still_saves_the_failure(self):
        save_started, save_gate, recorded = asyncio.Event(), asyncio.Event(), []

        async def fail_attempt(attempt_id, error, state="failed"):
            save_started.set()
            await save_gate.wait()
            recorded.append((error, state))

        self.stack.enter_context(patch.object(conversations, "fail_attempt", fail_attempt))
        async with endpoint():
            self.stack.enter_context(patch.object(main, "query_engine", self.engine_with_model_stages(generate)))
            request = main.QueryRequest(question="Synthetic question", conversation_id=uuid.uuid4(), mode="strict",
                                        submission_id=uuid.uuid4())
            response = await main.query_stream(request)

            async def until_error():
                async for chunk in response.body_iterator:
                    if '"type": "error"' in (chunk.decode() if isinstance(chunk, bytes) else chunk):
                        return

            await asyncio.wait_for(until_error(), 3)  # the reader has its error; the failure save is under way
            await asyncio.wait_for(save_started.wait(), 3)
            worker = next(iter(main._background_workers))
            worker.cancel()  # shutdown
            await asyncio.sleep(0.05)
            self.assertFalse(worker.done())  # the worker joins the save
            save_gate.set()
            await asyncio.wait_for(asyncio.gather(worker, return_exceptions=True), 3)
        self.assertEqual(recorded, [(main.QUERY_FAILED, "failed")])

    async def test_a_stream_closed_before_its_question_has_started_ends_the_question(self):
        state = {"running": False}

        async def question(*args, **kwargs):
            state["running"] = True
            try:
                await asyncio.Event().wait()
            finally:
                state["running"] = False

        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "query", question))
        events = engine.query_stream("Synthetic question")
        await events.__anext__()  # the first status
        step = asyncio.create_task(events.__anext__())
        await asyncio.sleep(0)  # the stream has started the question and waits one loop turn
        step.cancel()  # shutdown cancels it there
        with contextlib.suppress(asyncio.CancelledError):
            await step
        await asyncio.sleep(0.05)
        self.assertFalse(state["running"])  # the question did not outlive its stream

    async def test_a_question_that_fails_after_the_expired_event_leaves_no_unretrieved_error(self):
        async def question(*args, **kwargs):
            await asyncio.sleep(BUDGET + 0.2)
            raise RuntimeError("Synthetic failure after the budget")

        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "query", question))
        reported = []
        loop = asyncio.get_running_loop()
        previous = loop.get_exception_handler()
        loop.set_exception_handler(lambda _loop, context: reported.append(context.get("message")))
        try:
            events = engine.query_stream("Synthetic question")
            self.assertEqual((await events.__anext__())["type"], "status")
            self.assertEqual((await events.__anext__())["type"], "expired")
            await asyncio.sleep(0.5)  # the question has failed by now, before the consumer closes the stream
            await events.aclose()
            del events
            gc.collect()
            await asyncio.sleep(0)
        finally:
            loop.set_exception_handler(previous)
        self.assertEqual(reported, [])

    async def test_an_answer_that_arrives_after_the_deadline_is_not_a_success_even_if_the_loop_was_too_busy_to_fire_the_timer(self):
        from openai import APITimeoutError

        async def blocked(question, conversation_history, mode):
            time.sleep(BUDGET + 0.15)  # a stalled write blocks the loop; the timer cannot fire before this returns
            return {"answer": "synthetic answer", "sources": []}

        engine = query_module.QueryEngine()
        self.stack.enter_context(patch.object(engine, "_query", blocked))
        with self.assertRaises(APITimeoutError):
            await engine.query("Synthetic question")
        with self.assertRaises(APITimeoutError):  # and the stream reports no complete event
            [event async for event in engine.query_stream("Synthetic question")]

    async def test_an_accepted_answer_returns_without_yielding_after_its_last_check(self):
        marks = []

        async def check(result):
            asyncio.get_running_loop().call_soon(marks.append, "yielded")  # runs at the next loop iteration
            return True

        engine = self.engine_with_cache(valid=True, cache_set=AsyncMock())
        with patch.object(engine, "_check_delivery_snapshot", check):
            await engine.query("Synthetic question")
        self.assertEqual(marks, [])

    async def test_shutdown_waits_for_cache_cleanup_left_by_cancelled_questions(self):
        from contextlib import ExitStack

        done = []

        async def cleanup():
            await asyncio.sleep(0.05)
            done.append("cleaned")

        async def close():
            self.assertEqual(done, ["cleaned"], "Dependencies closed before the cache cleanup finished")

        work = asyncio.create_task(cleanup())
        query_module._cache_work.add(work)
        work.add_done_callback(query_module._cache_work.discard)
        with ExitStack() as stack:
            stack.enter_context(patch.object(main, "_auto_sync_loop", AsyncMock()))
            stack.enter_context(patch.object(main, "_entity_steward_loop", AsyncMock()))
            for dependency in (main.graph_store, main.embeddings_store, main.conversations):
                stack.enter_context(patch.object(dependency, "init", AsyncMock()))
            for dependency in (main.query_engine, main.extractor, main.classifier, main.strands_orchestrator,
                               main.graph_store, main.embeddings_store, main.conversations):
                stack.enter_context(patch.object(dependency, "close", close))
            async with main.lifespan(main.app):
                pass
        self.assertEqual(done, ["cleaned"])

    async def test_a_candidate_is_written_and_kept_when_nothing_expires(self):
        calls = []

        async def cache_set(cache, key, value, ttl=None):
            calls.append("evict" if value is None else "write")

        engine = self.engine_with_cache(valid=True, cache_set=cache_set)
        result = await engine.query("Synthetic question")
        self.assertEqual(result["answer"], "synthetic answer")
        self.assertEqual(calls, ["write"])

    async def test_a_rejected_candidate_is_evicted_before_the_question_returns(self):
        calls = []

        async def cache_set(cache, key, value, ttl=None):
            calls.append("evict" if value is None else "write")

        engine = self.engine_with_cache(valid=False, cache_set=cache_set)
        await engine.query("Synthetic question")
        self.assertEqual(calls, ["write", "evict"])


if __name__ == "__main__":
    unittest.main()
