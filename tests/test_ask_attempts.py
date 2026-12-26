"""Tracked Ask attempts use production SQL against an isolated disposable schema (opt in)."""

import asyncio
import copy
import json
import os
import unittest
import uuid
from unittest.mock import AsyncMock, patch

import asyncpg
import httpx

from tests.runtime import configure_test_environment

configure_test_environment()

from app import conversations, main
from tests.test_query_persistence import GATEWAY, final_payload
from tests.test_storage_integrity import local_url

FIRST_STEP = "Retrieving source evidence and auditing the complete answer…"
LATER_STEP = "Source checks are still running…"


class GatedEngine:
    """Synthetic engine: each call waits on `release` so tests can observe a running attempt."""

    model = "synthetic-default-model"

    def __init__(self):
        self.calls = 0
        self.running = 0
        self.peak = 0
        self.started = asyncio.Event()
        self.before_first_status = asyncio.Event()
        self.release = asyncio.Event()
        self.behavior = "complete"
        self.hold_before_status = False
        self.histories = []
        self.inputs = []  # the question, history, model and mode of each stream call

    async def _run(self):
        self.calls += 1
        self.running += 1
        self.peak = max(self.peak, self.running)
        self.started.set()
        try:
            await self.release.wait()
        finally:
            self.running -= 1
        if self.behavior == "error":
            raise RuntimeError(f"Synthetic generation failure at {GATEWAY}")
        payload = copy.deepcopy(final_payload())
        if self.behavior == "missing_finalization":
            payload.pop("finalization")
        return payload

    async def query(self, *_args, **kwargs):
        self.histories.append(kwargs.get("conversation_history"))
        return await self._run()

    async def query_stream(self, *args, **kwargs):
        self.histories.append(kwargs.get("conversation_history"))
        self.inputs.append({"question": args[0], "history": kwargs.get("conversation_history"),
                            "model": kwargs.get("model_override"), "mode": kwargs.get("mode")})
        if self.hold_before_status:
            self.before_first_status.set()
            await self.release.wait()
            self.release.clear()
        yield {"type": "status", "message": FIRST_STEP}
        yield {"type": "status", "message": LATER_STEP}
        yield {"type": "answer_chunk", "content": "UNVERIFIED DRAFT 999 USD"}
        task = asyncio.create_task(self._run())
        try:
            while not task.done():
                await asyncio.wait({task}, timeout=0.01)
                if not task.done():
                    yield {"type": "status", "message": LATER_STEP}
            yield {"type": "complete", **task.result()}
        finally:
            task.cancel()  # like QueryEngine.query_stream: a cancelled stream ends its query


@unittest.skipUnless(os.environ.get("STORAGE_TEST_DSN"), "Set STORAGE_TEST_DSN for disposable PostgreSQL")
class AskAttemptTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.dsn = local_url("STORAGE_TEST_DSN")
        self.schema = "ask_attempts_" + uuid.uuid4().hex
        admin = await asyncpg.connect(self.dsn)
        try:
            await admin.execute(f"CREATE SCHEMA {self.schema}")
        finally:
            await admin.close()
        self.settings = {"search_path": self.schema}
        self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=6, server_settings=self.settings)
        async with self.pool.acquire() as conn:
            await conn.execute(conversations.INIT_SQL)
        self.engine = GatedEngine()
        self.patches = [patch.object(conversations, "_pool", self.pool), patch.object(main, "query_engine", self.engine),
                        patch.object(conversations, "source_dates", AsyncMock(return_value={}))]
        for active in self.patches:
            active.start()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://synthetic.local")

    async def asyncTearDown(self):
        await self.client.aclose()
        self.engine.release.set()
        for worker in list(main._background_workers):
            await asyncio.wait_for(worker, timeout=2)
        for active in reversed(self.patches):
            active.stop()
        await self.pool.close()
        admin = await asyncpg.connect(self.dsn)
        try:
            await admin.execute(f"DROP SCHEMA {self.schema} CASCADE")
        finally:
            await admin.close()

    async def other_connection(self):
        """A second connection, outside the application pool, sees only committed rows."""
        conn = await asyncpg.connect(self.dsn, server_settings=self.settings)
        self.addAsyncCleanup(conn.close)
        return conn

    async def conversation(self):
        return (await conversations.create_conversation())["id"]

    def body(self, conv_id, submission_id=None, **overrides):
        body = {"question": "Synthetic question", "conversation_id": conv_id, "mode": "strict"}
        if submission_id is not None:
            body["submission_id"] = str(submission_id)
        return {**body, **overrides}

    async def status(self, conv_id, attempt_id=None):
        params = {"attempt_id": str(attempt_id)} if attempt_id else {}
        return await self.client.get(f"/conversations/{conv_id}/status", params=params)

    async def wait_for_state(self, conv_id, state):
        for _ in range(200):
            response = await self.status(conv_id)
            if response.status_code == 200 and response.json()["state"] == state:
                return response.json()
            await asyncio.sleep(0.01)
        self.fail(f"Attempt never reached {state}: {response.text}")

    async def test_status_after_acceptance_survives_disconnect_and_reports_success(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        self.engine.hold_before_status = True
        save_step, later_step_saved = conversations.set_attempt_step, asyncio.Event()

        async def signal_when_saved(attempt_id, step):
            await save_step(attempt_id, step)
            if step == LATER_STEP:
                later_step_saved.set()

        saving = patch.object(conversations, "set_attempt_step", signal_when_saved)
        saving.start()
        self.addCleanup(saving.stop)
        request = asyncio.create_task(self.client.post("/query/stream", json=self.body(conv_id, submission, mode="quick")))
        await asyncio.wait_for(self.engine.before_first_status.wait(), 2)
        starting = (await self.status(conv_id)).json()
        self.assertEqual(starting["step"], "Starting")
        self.assertEqual(starting["state"], "running")
        self.assertEqual(starting["attempt_id"], str(submission))
        self.assertEqual(starting["mode"], "quick")
        self.assertEqual(starting["model"], "synthetic-default-model")
        self.assertEqual(starting["question"]["content"], "Synthetic question")
        history = (await self.client.get(f"/conversations/{conv_id}")).json()["messages"]
        self.assertEqual([(m["id"], m["role"]) for m in history], [(starting["question"]["message_id"], "user")])

        self.engine.release.set()
        await asyncio.wait_for(self.engine.started.wait(), 2)
        self.engine.release.clear()
        # Step writes run in the background, so the query can start before its step is saved.
        await asyncio.wait_for(later_step_saved.wait(), 2)
        running = (await self.status(conv_id, submission)).json()
        self.assertEqual(running["step"], LATER_STEP)
        self.assertEqual(running["started_at"], starting["started_at"])
        self.assertGreaterEqual(running["elapsed_ms"], starting["elapsed_ms"])
        calls = self.engine.calls
        for _ in range(3):
            self.assertEqual((await self.status(conv_id)).json()["step"], LATER_STEP)
        self.assertEqual(self.engine.calls, calls)

        self.engine.release.set()
        response = await asyncio.wait_for(request, 2)
        events = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]
        self.assertEqual(events[-1]["type"], "complete")
        done = (await self.status(conv_id)).json()
        self.assertEqual(done["state"], "succeeded")
        self.assertIsNone(done["error"])
        assistant = next(m for m in (await self.client.get(f"/conversations/{conv_id}")).json()["messages"]
                         if m["id"] == done["assistant_message_id"])
        self.assertEqual(assistant["role"], "assistant")
        self.assertEqual(assistant["content"], final_payload()["answer"])
        self.assertEqual(assistant["finalization"], final_payload()["finalization"])
        self.assertEqual(assistant["evidence"], final_payload()["evidence"])

    async def test_reopened_streamed_answers_carry_their_duration_and_older_ones_none(self):
        self.engine.release.set()
        old = await self.conversation()
        await conversations.add_message(old, "assistant", "Saved before durations were stored")
        for body in (self.body(await self.conversation(), uuid.uuid4()), self.body(await self.conversation())):
            await self.client.post("/query/stream", json=body)
            [answer] = [m for m in await self.messages(body["conversation_id"]) if m["role"] == "assistant"]
            self.assertIsInstance(answer["query_time_ms"], int)
            self.assertGreaterEqual(answer["query_time_ms"], 0)
        self.assertIsNone((await self.messages(old))[0]["query_time_ms"])

    async def test_second_client_reads_status_after_stream_client_disconnects(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        request_body = json.dumps(self.body(conv_id, submission)).encode()
        request_sent = False

        async def receive():
            nonlocal request_sent
            if not request_sent:
                request_sent = True
                return {"type": "http.request", "body": request_body, "more_body": False}
            await self.engine.started.wait()
            return {"type": "http.disconnect"}

        async def send(_message):
            pass

        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.0"}, "http_version": "1.1",
                 "method": "POST", "scheme": "http", "path": "/query/stream", "raw_path": b"/query/stream",
                 "query_string": b"", "headers": [(b"content-type", b"application/json")],
                 "client": ("127.0.0.1", 1), "server": ("synthetic.local", 80), "root_path": ""}
        await asyncio.wait_for(main.app(scope, receive, send), timeout=2)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://second.local") as second:
            running = (await second.get(f"/conversations/{conv_id}/status")).json()
        self.assertEqual((running["attempt_id"], running["state"]), (str(submission), "running"))
        self.engine.release.set()
        done = await self.wait_for_state(conv_id, "succeeded")
        self.assertIsNotNone(done["assistant_message_id"])
        self.assertEqual(self.engine.calls, 1)

    async def test_same_submission_twice_concurrently_saves_one_question_and_calls_engine_once(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        first = asyncio.create_task(self.client.post("/query", json=self.body(conv_id, submission)))
        second = asyncio.create_task(self.client.post("/query", json=self.body(conv_id, submission)))
        await asyncio.wait_for(self.engine.started.wait(), 2)
        self.engine.release.set()
        responses = sorted([await first, await second], key=lambda r: r.status_code)
        self.assertEqual([r.status_code for r in responses], [200, 409])
        self.assertEqual(responses[1].json()["detail"]["reason"], "already_submitted")
        self.assertEqual(responses[1].json()["detail"]["attempt_id"], str(submission))
        self.assertEqual(self.engine.calls, 1)
        db = await self.other_connection()
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM conversation_messages WHERE role = 'user'"), 1)

        retry = await self.client.post("/query", json=self.body(conv_id, submission))
        self.assertEqual((retry.status_code, retry.json()["detail"]["state"]), (409, "succeeded"))
        changed = await self.client.post("/query", json=self.body(conv_id, submission, question="Different question"))
        self.assertEqual(changed.json(), {"detail": {"reason": "submission_id_reused"}})
        elsewhere = await self.client.post("/query", json=self.body(await self.conversation(), submission))
        self.assertEqual(elsewhere.json(), {"detail": {"reason": "submission_id_reused"}})
        self.assertEqual(self.engine.calls, 1)
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM conversation_messages WHERE role = 'user'"), 1)

    async def test_distinct_submissions_race_for_one_conversation_but_not_across_conversations(self):
        conv_id, other_conv = await self.conversation(), await self.conversation()
        ids = [uuid.uuid4(), uuid.uuid4()]
        racing = [asyncio.create_task(self.client.post("/query", json=self.body(conv_id, i))) for i in ids]
        independent = asyncio.create_task(self.client.post("/query", json=self.body(other_conv, uuid.uuid4())))
        rejected = next(iter((await asyncio.wait(racing, return_when=asyncio.FIRST_COMPLETED))[0])).result()
        self.assertEqual(rejected.status_code, 409)
        detail = rejected.json()["detail"]
        self.assertEqual(detail["reason"], "attempt_active")
        winner = (await self.status(conv_id)).json()["attempt_id"]
        self.assertEqual(detail["attempt_id"], winner)
        for _ in range(200):
            if self.engine.running == 2:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(self.engine.peak, 2)

        legacy = asyncio.create_task(self.client.post("/query/stream", json=self.body(conv_id)))
        self.engine.release.set()
        results = [await task for task in racing] + [await independent, await legacy]
        self.assertEqual(sorted(r.status_code for r in results), [200, 200, 200, 409])
        status = (await self.status(conv_id)).json()
        self.assertEqual((status["attempt_id"], status["state"]), (winner, "succeeded"))
        db = await self.other_connection()
        tracked = await db.fetchrow("SELECT user_message_id, assistant_message_id FROM ask_attempts WHERE id = $1",
                                    uuid.UUID(winner))
        self.assertEqual(status["question"]["message_id"], str(tracked["user_message_id"]))
        self.assertEqual(status["assistant_message_id"], str(tracked["assistant_message_id"]))
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM conversation_messages WHERE conversation_id = $1",
                                           uuid.UUID(conv_id)), 4)
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM ask_attempts"), 2)

    async def test_failure_between_question_and_attempt_writes_persists_neither(self):
        conv_id = await self.conversation()
        insert = conversations._insert_message

        async def fail_after_user(conn, conv, role, *args, **kwargs):
            message = await insert(conn, conv, role, *args, **kwargs)
            raise RuntimeError("Synthetic failure between writes")

        with patch.object(conversations, "_insert_message", fail_after_user), self.assertRaises(RuntimeError):
            await self.client.post("/query/stream", json=self.body(conv_id, uuid.uuid4()))
        db = await self.other_connection()
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM conversation_messages"), 0)
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM ask_attempts"), 0)
        self.assertEqual(self.engine.calls, 0)

    async def test_failure_between_answer_and_success_writes_persists_neither_and_fails_safely(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        insert = conversations._insert_message

        async def fail_after_assistant(conn, conv, role, *args, **kwargs):
            message = await insert(conn, conv, role, *args, **kwargs)
            if role == "assistant":
                raise RuntimeError("Synthetic failure between writes")
            return message

        self.engine.release.set()
        with patch.object(conversations, "_insert_message", fail_after_assistant), self.assertLogs("app.main", "ERROR"):
            response = await self.client.post("/query/stream", json=self.body(conv_id, submission))
        types = [json.loads(line[6:])["type"] for line in response.text.splitlines() if line.startswith("data: ")]
        self.assertEqual(types[-1], "error")
        self.assertNotIn("complete", types)
        db = await self.other_connection()
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM conversation_messages WHERE role = 'assistant'"), 0)
        row = await db.fetchrow("SELECT state, assistant_message_id, error FROM ask_attempts WHERE id = $1", submission)
        self.assertEqual((row["state"], row["assistant_message_id"]), ("failed", None))
        status = (await self.status(conv_id)).json()
        self.assertEqual((status["state"], status["error"]), ("failed", main.QUERY_FAILED))
        history = (await self.client.get(f"/conversations/{conv_id}")).json()["messages"]
        self.assertEqual([(m["role"], m["content"]) for m in history], [("user", "Synthetic question")])
        self.assertNotIn("UNVERIFIED DRAFT", json.dumps(history))

    async def test_generation_errors_and_unfinalized_answers_leave_safe_failures(self):
        self.engine.release.set()
        self.engine.behavior = "error"
        for path in ("/query", "/query/stream"):
            conv_id, submission = await self.conversation(), uuid.uuid4()
            with self.assertLogs("app.main", "ERROR"):
                response = await self.client.post(path, json=self.body(conv_id, submission))
            self.assertNotIn(GATEWAY, response.text)
            status = (await self.status(conv_id, submission)).json()
            self.assertEqual((status["state"], status["error"], status["assistant_message_id"]),
                             ("failed", main.QUERY_FAILED, None))
            self.assertNotIn(GATEWAY, json.dumps(status))
        self.engine.behavior = "missing_finalization"
        conv_id = await self.conversation()
        with self.assertLogs("app.main", "ERROR"):
            response = await self.client.post("/query/stream", json=self.body(conv_id, uuid.uuid4()))
        self.assertNotIn('"type": "complete"', response.text)
        self.assertEqual((await self.status(conv_id)).json()["state"], "failed")
        # A failed attempt frees the conversation for the next tracked submission.
        self.engine.behavior = "complete"
        retry = await self.client.post("/query", json=self.body(conv_id, uuid.uuid4()))
        self.assertEqual(retry.status_code, 200, retry.text)

    async def test_failed_step_write_keeps_the_answer(self):
        self.engine.release.set()
        conv_id = await self.conversation()
        with patch.object(conversations, "set_attempt_step", AsyncMock(side_effect=RuntimeError("Synthetic step failure"))), \
                self.assertLogs("app.main", "ERROR"):
            response = await self.client.post("/query/stream", json=self.body(conv_id, uuid.uuid4()))
        self.assertIn('"type": "complete"', response.text)
        self.assertEqual((await self.status(conv_id)).json()["state"], "succeeded")

    async def test_cancelled_attempts_are_interrupted_instead_of_blocking_the_conversation(self):
        for path in ("/query", "/query/stream"):
            conv_id = await self.conversation()
            self.engine.started.clear()
            request = asyncio.create_task(self.client.post(path, json=self.body(conv_id, uuid.uuid4())))
            await asyncio.wait_for(self.engine.started.wait(), 2)
            workers = list(main._background_workers)
            entered, gate = asyncio.Event(), asyncio.Event()
            with self.gate_fail_attempt(entered, gate):
                # Shutdown cancels the stream worker; a dropped request cancels /query. Repeat it during the failure write.
                await self.cancel_twice((workers or [request])[0], entered)
                gate.set()
                await asyncio.gather(request, *workers, return_exceptions=True)
            self.assertEqual((await self.status(conv_id)).json()["state"], "interrupted", path)
            self.engine.release.set()
            retry = await self.client.post("/query", json=self.body(conv_id, uuid.uuid4()))
            self.assertEqual(retry.status_code, 200, retry.text)
            self.engine.release.clear()

    async def cancel_twice(self, task, cleanup_started):
        """Cancel, wait until the cancellation handler's cleanup is under way, then cancel again."""
        task.cancel()
        await asyncio.wait_for(cleanup_started.wait(), 2)
        task.cancel()

    def gate_fail_attempt(self, entered, gate):
        original = conversations.fail_attempt

        async def gated(*args):
            entered.set()
            await gate.wait()
            return await original(*args)
        return patch.object(conversations, "fail_attempt", gated)

    async def assert_interrupted_and_reusable(self, conv_id, submission, label):
        db = await self.other_connection()
        row = await db.fetchrow("SELECT state, error FROM ask_attempts WHERE id = $1", submission)
        self.assertEqual((row["state"], row["error"]), ("interrupted", None), label)
        roles = await db.fetch("SELECT role FROM conversation_messages WHERE conversation_id = $1", uuid.UUID(conv_id))
        self.assertEqual([r["role"] for r in roles], ["user"], label)
        self.assertEqual(self.engine.calls, 0, label)
        self.engine.release.set()
        retry = await self.client.post("/query", json=self.body(conv_id, uuid.uuid4()))
        self.assertEqual(retry.status_code, 200, (label, retry.text))
        self.engine.release.clear()
        self.engine.calls = 0

    async def test_cancel_after_admission_commits_interrupts_the_attempt(self):
        original = conversations.start_attempt
        for path in ("/query", "/query/stream"):
            conv_id, submission = await self.conversation(), uuid.uuid4()
            committed, released, cleanup_started = asyncio.Event(), asyncio.Event(), asyncio.Event()

            async def slow_release(*args):
                history = await original(*args)
                committed.set()
                await released.wait()  # the connection release after COMMIT
                return history

            async def fail_if_admitted(*args):
                cleanup_started.set()
                return await original_cleanup(*args)

            original_cleanup = main._fail_if_admitted
            with patch.object(conversations, "start_attempt", slow_release), \
                    patch.object(main, "_fail_if_admitted", fail_if_admitted):
                request = asyncio.create_task(self.client.post(path, json=self.body(conv_id, submission)))
                await asyncio.wait_for(committed.wait(), 2)
                await self.cancel_twice(request, cleanup_started)  # the second cancel lands while cleanup awaits the admission
                released.set()
                await asyncio.gather(request, return_exceptions=True)
            self.assertTrue(request.cancelled(), path)
            await self.assert_interrupted_and_reusable(conv_id, submission, path)

    async def test_cancelled_duplicate_admission_leaves_the_owner_running(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        owner = asyncio.create_task(self.client.post("/query", json=self.body(conv_id, submission)))
        await asyncio.wait_for(self.engine.started.wait(), 2)
        original, entered, gate = conversations.start_attempt, asyncio.Event(), asyncio.Event()

        async def delayed(*args):
            entered.set()
            await gate.wait()
            return await original(*args)

        with patch.object(conversations, "start_attempt", delayed):
            duplicate = asyncio.create_task(self.client.post("/query", json=self.body(conv_id, submission)))
            await asyncio.wait_for(entered.wait(), 2)
            duplicate.cancel()
            await asyncio.sleep(0)
            gate.set()
            await asyncio.gather(duplicate, return_exceptions=True)
        self.assertEqual((await self.status(conv_id, submission)).json()["state"], "running")
        self.engine.release.set()
        self.assertEqual((await owner).status_code, 200)
        self.assertEqual((await self.status(conv_id, submission)).json()["state"], "succeeded")
        self.assertEqual(self.engine.calls, 1)

    async def test_stream_worker_cancelled_before_its_first_step_interrupts_the_attempt(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        # Call the endpoint directly: its worker exists, and nothing has yielded to the loop since.
        await main.query_stream(main.QueryRequest(**self.body(conv_id, submission)))
        workers = list(main._background_workers)
        self.assertEqual(len(workers), 1)
        entered, gate = asyncio.Event(), asyncio.Event()
        with self.gate_fail_attempt(entered, gate):
            # Lifespan shutdown cancels; the second cancel hits the failure write.
            await self.cancel_twice(workers[0], entered)
            gate.set()
            await asyncio.gather(*workers, return_exceptions=True)
        # The query starts with the stream, before its first progress write ends, and the cancel ends it.
        await asyncio.sleep(0)
        self.assertEqual(self.engine.running, 0)
        self.engine.calls = 0
        await self.assert_interrupted_and_reusable(conv_id, submission, "stream worker")

    async def test_status_is_scoped_to_its_conversation_and_deleted_with_it(self):
        self.engine.release.set()
        conv_id, other_conv, submission = await self.conversation(), await self.conversation(), uuid.uuid4()
        self.assertEqual((await self.client.post("/query", json=self.body(conv_id, submission))).status_code, 200)
        self.assertEqual((await self.status(other_conv, submission)).status_code, 404)
        self.assertEqual((await self.status(other_conv)).status_code, 404)
        self.assertEqual((await self.client.get(f"/conversations/{conv_id}/status?attempt_id=x")).status_code, 422)
        self.assertEqual((await self.client.get("/conversations/x/status")).status_code, 422)
        self.assertEqual((await self.client.delete(f"/conversations/{conv_id}")).status_code, 200)
        db = await self.other_connection()
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM ask_attempts"), 0)
        self.assertEqual((await self.status(conv_id)).status_code, 404)

    async def test_tracked_requests_keep_the_query_validation_checks(self):
        missing, submission = str(uuid.uuid4()), uuid.uuid4()
        for path in ("/query", "/query/stream"):
            unknown = await self.client.post(path, json=self.body(missing, submission))
            self.assertEqual(unknown.status_code, 404, unknown.text)
            malformed = await self.client.post(path, json=self.body(await self.conversation(), "x"))
            self.assertEqual(malformed.status_code, 422, malformed.text)
            stateless = await self.client.post(path, json={"question": "Synthetic question", "submission_id": str(submission)})
            self.assertEqual(stateless.status_code, 422, stateless.text)
        self.assertEqual(self.engine.calls, 0)
        db = await self.other_connection()
        self.assertEqual(await db.fetchval("SELECT COUNT(*) FROM conversation_messages"), 0)

    def replace_process(self):
        """Act as the replacement API process: a new boot ID and no live workers. The old workers keep the old boot's
        writes, which the fence must reject."""
        for active in (patch.object(conversations, "OWNER", uuid.uuid4()), patch.object(conversations, "_live", set())):
            active.start()
            self.addCleanup(active.stop)
        return conversations.reconcile_prior_boots()

    async def held_stream(self, conv_id, submission, **overrides):
        self.engine.started.clear()
        request = asyncio.create_task(self.client.post("/query/stream", json=self.body(conv_id, submission, **overrides)))
        await asyncio.wait_for(self.engine.started.wait(), 2)
        return request

    async def messages(self, conv_id):
        return (await self.client.get(f"/conversations/{conv_id}")).json()["messages"]

    async def test_replacement_process_interrupts_the_held_attempt_and_rejects_its_late_answer(self):
        # An answered conversation and one saved before tracked attempts.
        self.engine.release.set()
        answered = await self.conversation()
        self.assertEqual((await self.client.post("/query", json=self.body(answered, uuid.uuid4()))).status_code, 200)
        legacy = await self.conversation()
        await conversations.add_message(legacy, "user", "Old question")
        self.engine.release.clear()

        conv_id, submission = await self.conversation(), uuid.uuid4()
        request = await self.held_stream(conv_id, submission, mode="quick", model="synthetic-chosen-model")
        self.assertEqual((await self.status(conv_id)).json()["state"], "running")
        self.assertEqual(await self.replace_process(), 1)
        calls = self.engine.calls

        for _ in range(3):  # refresh, a second reader, a restored connection
            status = (await self.status(conv_id)).json()
            self.assertEqual((status["attempt_id"], status["state"], status["error"]), (str(submission), "interrupted", None))
            self.assertEqual((status["mode"], status["model"]), ("quick", "synthetic-chosen-model"))
            self.assertEqual(status["question"]["content"], "Synthetic question")
        self.assertEqual([(m["role"], m["content"]) for m in await self.messages(conv_id)], [("user", "Synthetic question")])
        self.assertEqual(self.engine.calls, calls)

        # The old worker finishes after the replacement: its answer must not be saved.
        with self.assertLogs("app.main", "ERROR"):
            self.engine.release.set()
            response = await asyncio.wait_for(request, 2)
        self.assertNotIn('"type": "complete"', response.text)
        self.assertEqual((await self.status(conv_id)).json()["state"], "interrupted")
        self.assertEqual([m["role"] for m in await self.messages(conv_id)], ["user"])

        # Finished and legacy conversations are never reclassified.
        done = (await self.status(answered)).json()
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual([m["id"] for m in await self.messages(answered) if m["role"] == "assistant"],
                         [done["assistant_message_id"]])
        self.assertEqual((await self.status(legacy)).status_code, 404)
        self.assertEqual(await conversations.reconcile_prior_boots(), 0)

    async def test_retry_runs_the_saved_question_once_and_two_readers_start_one_attempt(self):
        self.engine.release.set()
        conv_id = await self.conversation()
        self.assertEqual((await self.client.post("/query", json=self.body(conv_id, uuid.uuid4(), question="Earlier question"))).status_code, 200)
        self.engine.release.clear()
        old = uuid.uuid4()
        request = await self.held_stream(conv_id, old, mode="quick", model="synthetic-chosen-model")
        workers = list(main._background_workers)
        workers[0].cancel()  # graceful shutdown cancels the worker
        await asyncio.gather(request, *workers, return_exceptions=True)
        interrupted = (await self.status(conv_id)).json()
        self.assertEqual(interrupted["state"], "interrupted")
        calls = self.engine.calls

        # Two readers press Retry at once; the request settings are ignored in favour of the saved ones.
        self.engine.started.clear()
        ids = [uuid.uuid4(), uuid.uuid4()]
        retries = [asyncio.create_task(self.client.post("/query/stream", json=self.body(
            conv_id, i, retry_of=str(old), question="Edited text", mode="deep"))) for i in ids]
        await asyncio.wait_for(self.engine.started.wait(), 2)
        rejected = next(iter((await asyncio.wait(retries, return_when=asyncio.FIRST_COMPLETED))[0])).result()
        self.assertEqual(rejected.status_code, 409)
        running = (await self.status(conv_id)).json()
        self.assertEqual(rejected.json()["detail"], {"reason": "attempt_active", "attempt_id": running["attempt_id"]})
        self.assertIn(uuid.UUID(running["attempt_id"]), ids)
        self.assertEqual((running["state"], running["mode"], running["model"]), ("running", "quick", "synthetic-chosen-model"))
        self.assertEqual(running["question"], interrupted["question"])
        self.assertGreater(running["started_at"], interrupted["started_at"])
        self.assertLess(running["elapsed_ms"], interrupted["elapsed_ms"] + 1000)

        self.engine.release.set()
        results = [await task for task in retries]
        self.assertEqual(sorted(r.status_code for r in results), [200, 409])
        self.assertEqual(self.engine.calls, calls + 1)
        sent = self.engine.inputs[-1]
        self.assertEqual((sent["question"], sent["mode"], sent["model"]), ("Synthetic question", "quick", "synthetic-chosen-model"))
        self.assertEqual([m["content"] for m in sent["history"]], ["Earlier question", final_payload()["answer"]])
        done = (await self.status(conv_id)).json()
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual([(m["role"], m["content"]) for m in await self.messages(conv_id)][2:],
                         [("user", "Synthetic question"), ("assistant", final_payload()["answer"])])

        # The old attempt and the succeeded retry cannot run again.
        for target in (old, uuid.UUID(done["attempt_id"])):
            again = await self.client.post("/query/stream", json=self.body(conv_id, uuid.uuid4(), retry_of=str(target)))
            self.assertEqual(again.json()["detail"], {"reason": "not_retryable", "attempt_id": done["attempt_id"],
                                                      "state": "succeeded"})
        unknown = await self.client.post("/query", json=self.body(await self.conversation(), uuid.uuid4(), retry_of=str(old)))
        self.assertEqual(unknown.json()["detail"], {"reason": "not_retryable", "attempt_id": None, "state": None})
        stateless = await self.client.post("/query", json=self.body(conv_id, retry_of=str(old)))
        self.assertEqual(stateless.status_code, 422)
        self.assertEqual(self.engine.calls, calls + 1)

        # "Ask again in Deep mode" is a new submission: it saves a new user turn.
        self.assertEqual((await self.client.post("/query", json=self.body(conv_id, uuid.uuid4(), mode="deep"))).status_code, 200)
        self.assertEqual([m["role"] for m in await self.messages(conv_id)].count("user"), 3)

    async def test_retry_of_a_tracked_failure_reuses_its_turn(self):
        self.engine.release.set()
        self.engine.behavior = "error"
        conv_id, failed = await self.conversation(), uuid.uuid4()
        with self.assertLogs("app.main", "ERROR"):
            await self.client.post("/query/stream", json=self.body(conv_id, failed))
        self.engine.behavior = "complete"
        retry = await self.client.post("/query/stream", json=self.body(conv_id, uuid.uuid4(), retry_of=str(failed)))
        self.assertIn('"type": "complete"', retry.text)
        self.assertEqual(self.engine.inputs[-1]["history"], [])
        self.assertEqual([m["role"] for m in await self.messages(conv_id)], ["user", "assistant"])

    async def test_worker_that_ends_during_a_database_outage_settles_when_storage_returns(self):
        class Outage:
            def acquire(self):
                raise ConnectionRefusedError("Synthetic database outage")

        # The answer cannot be saved, nor the failure: the next read after recovery saves the failure.
        conv_id, submission = await self.conversation(), uuid.uuid4()
        request = await self.held_stream(conv_id, submission)
        with patch.object(conversations, "_pool", Outage()), self.assertLogs("app.main", "ERROR"):
            self.engine.release.set()
            await asyncio.wait_for(request, 2)
            for worker in list(main._background_workers):
                await asyncio.wait_for(worker, 2)
        db = await self.other_connection()
        self.assertEqual(await db.fetchval("SELECT state FROM ask_attempts WHERE id = $1", submission), "running")
        status = (await self.status(conv_id)).json()
        self.assertEqual((status["state"], status["error"]), ("failed", main.QUERY_FAILED))
        self.assertEqual([m["role"] for m in await self.messages(conv_id)], ["user"])

        # The answer commits but its acknowledgement is lost, then the failure write meets the outage.
        self.engine.release.clear()
        conv_id, submission = await self.conversation(), uuid.uuid4()
        request = await self.held_stream(conv_id, submission)
        original, pool = conversations.complete_attempt, self.pool

        async def committed_then_lost(*args, **kwargs):
            await original(*args, **kwargs)
            conversations._pool = Outage()
            raise ConnectionResetError("Synthetic lost commit acknowledgement")

        with patch.object(conversations, "complete_attempt", committed_then_lost), self.assertLogs("app.main", "ERROR"):
            self.engine.release.set()
            await asyncio.wait_for(request, 2)
            for worker in list(main._background_workers):
                await asyncio.wait_for(worker, 2)
        conversations._pool = pool
        status = (await self.status(conv_id)).json()
        self.assertEqual(status["state"], "succeeded")
        self.assertEqual([m["id"] for m in await self.messages(conv_id) if m["role"] == "assistant"],
                         [status["assistant_message_id"]])

    async def test_connection_release_failure_after_admission_does_not_leave_the_attempt_running(self):
        conv_id, submission = await self.conversation(), uuid.uuid4()
        real = self.pool

        class ReleaseFails:
            def acquire(self):
                context = real.acquire()

                class Acquired:
                    async def __aenter__(self):
                        return await context.__aenter__()

                    async def __aexit__(self, *exc):
                        await context.__aexit__(*exc)
                        raise ConnectionResetError("Synthetic failure releasing the connection")
                return Acquired()

        start = conversations.start_attempt

        async def admit_then_fail_release(*args):
            with patch.object(conversations, "_pool", ReleaseFails()):
                return await start(*args)

        with patch.object(conversations, "start_attempt", admit_then_fail_release), self.assertRaises(ConnectionResetError):
            await self.client.post("/query/stream", json=self.body(conv_id, submission))
        self.assertEqual(self.engine.calls, 0)
        self.assertEqual((await self.status(conv_id)).json()["state"], "interrupted")

    async def test_startup_upgrades_the_table_and_interrupts_running_rows_of_earlier_boots(self):
        conv_id = await self.conversation()
        message = await conversations.add_message(conv_id, "user", "Question from before the upgrade")
        async with self.pool.acquire() as conn:
            await conn.execute("ALTER TABLE ask_attempts DROP COLUMN owner")
            await conn.execute("""INSERT INTO ask_attempts (id, conversation_id, user_message_id, request_digest, mode, model)
                                  VALUES ($1, $2, $3, 'd', 'strict', 'm')""",
                               uuid.uuid4(), uuid.UUID(conv_id), uuid.UUID(message["id"]))
        with patch.object(conversations.asyncpg, "create_pool", AsyncMock(return_value=self.pool)):
            await conversations.init()
        status = (await self.status(conv_id)).json()
        self.assertEqual((status["state"], status["question"]["content"]), ("interrupted", "Question from before the upgrade"))

    async def test_history_saved_before_this_change_opens_and_schema_is_idempotent(self):
        conv_id = await self.conversation()
        async with self.pool.acquire() as conn:
            await conn.execute("DROP TABLE ask_attempts")
            await conn.execute("INSERT INTO conversation_messages (conversation_id, role, content) VALUES ($1, 'user', 'Old question'),"
                               " ($1, 'assistant', 'Old answer')", uuid.UUID(conv_id))
            await conn.execute(conversations.INIT_SQL)
            await conn.execute(conversations.INIT_SQL)
        history = await self.client.get(f"/conversations/{conv_id}")
        self.assertEqual(sorted(m["content"] for m in history.json()["messages"]), ["Old answer", "Old question"])
        self.assertEqual((await self.status(conv_id)).status_code, 404)
        self.engine.release.set()
        for path in ("/query", "/query/stream"):
            self.assertEqual((await self.client.post(path, json=self.body(conv_id, uuid.uuid4()))).status_code, 200)
            self.assertEqual((await self.status(conv_id)).json()["state"], "succeeded")
        # Each tracked query sees the earlier answers, read at admission, and not its own question.
        first, second = self.engine.histories
        self.assertEqual([m["content"] for m in first], ["Old question", "Old answer"])
        self.assertEqual([m["content"] for m in second],
                         ["Old question", "Old answer", "Synthetic question", final_payload()["answer"]])


if __name__ == "__main__":
    unittest.main()
