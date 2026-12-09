import asyncio
import copy
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from contextlib import ExitStack
import httpx

from tests.runtime import configure_test_environment
configure_test_environment()
import app.main as main


class MutationAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelling_broad_retrieval_drains_all_owned_children(self):
        from app.query import QueryEngine
        engine = object.__new__(QueryEngine)
        started, block = asyncio.Event(), asyncio.Event()
        children = []
        async def child(*args):
            children.append(asyncio.current_task())
            if len(children) == 3:
                started.set()
            await block.wait()
        with patch.object(engine, "_decompose_query", child), \
                patch.object(engine, "_retrieve_graph_documents", child), \
                patch.object(engine, "_retrieve", child), \
                patch.object(engine, "_retrieve_light", child):
            worker = asyncio.create_task(engine._execute_retrieval_plan(
                "All policies and invoices", {"broad_query": True,
                 "subqueries": [{"role": "primary", "query": "policies"}]}, "strict"))
            try:
                await asyncio.wait_for(started.wait(), 1)
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
                self.assertTrue(all(task.done() for task in children), "Retrieval children outlive their query")
            finally:
                worker.cancel()
                for task in children:
                    task.cancel()
                await asyncio.gather(worker, *children, return_exceptions=True)

    async def test_lifespan_drains_periodic_steward_before_closing_dependencies(self):
        started, drained = asyncio.Event(), asyncio.Event()
        workers = []
        async def steward(**kwargs):
            workers.append(asyncio.current_task())
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                drained.set()
        async def periodic():
            await main._run_entity_steward_task(reason="periodic")
            await asyncio.Event().wait()
        async def close():
            self.assertTrue(drained.is_set(), "Dependencies closed before Steward drained")
        try:
            with ExitStack() as stack:
                stack.enter_context(patch.object(main, "_tasks", {}))
                stack.enter_context(patch.object(main, "_schedule_task_cleanup"))
                stack.enter_context(patch.object(main, "_auto_sync_loop", AsyncMock()))
                stack.enter_context(patch.object(main, "_entity_steward_loop", periodic))
                stack.enter_context(patch.object(main.entity_steward, "run_once", steward))
                for dependency in (main.graph_store, main.embeddings_store, main.conversations):
                    stack.enter_context(patch.object(dependency, "init", AsyncMock()))
                for dependency in (main.query_engine, main.extractor, main.classifier,
                                   main.strands_orchestrator, main.graph_store,
                                   main.embeddings_store, main.conversations):
                    stack.enter_context(patch.object(dependency, "close", close))
                scan = asyncio.create_task(asyncio.Event().wait())
                stack.enter_context(patch.object(main, "_freshness_scan", scan))
                paperless_close = AsyncMock(side_effect=close)
                stack.enter_context(patch.object(main.paperless_client, "aclose", paperless_close))
                async with main.lifespan(main.app):
                    await asyncio.wait_for(started.wait(), 1)
                paperless_close.assert_awaited_once()
                self.assertTrue(scan.cancelled())
                self.assertTrue(all(worker.done() for worker in workers))
                self.assertEqual([task["status"] for task in main._tasks.values()], ["cancelled"])
        finally:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

    async def test_shutdown_finishes_a_streamed_ask_and_its_paperless_read_before_closing_the_client(self):
        from app.paperless import PaperlessClient
        from uuid import uuid4
        events, reads = [], []
        stuck = asyncio.Event()

        def unavailable(request):
            return httpx.Response(503)

        paperless = PaperlessClient()
        paperless.RETRY_BACKOFF_SECONDS = 60
        paperless._client = httpx.AsyncClient(transport=httpx.MockTransport(unavailable))
        real_aclose = paperless.aclose

        async def aclose():
            events.append(("close", all(read.done() for read in reads)))
            await real_aclose()

        async def stream(*args, **kwargs):
            # Like QueryEngine.query_stream: a task that reads Paperless, drained by the generator's finally.
            read = asyncio.create_task(paperless.get_document(7))
            reads.append(read)
            try:
                yield {"type": "status", "message": "Searching"}
                await read
            finally:
                await asyncio.sleep(0.05)  # cleanup that takes a moment, as a real drain can
                read.cancel()
                await asyncio.gather(read, return_exceptions=True)
                events.append("stream drained")

        async def step(attempt_id, message):
            await stuck.wait()  # the worker waits here, so its stream is suspended at a yield

        async def started(*args):
            events.append("worker started")

        try:
            with ExitStack() as stack:
                stack.enter_context(patch.object(main, "_tasks", {}))
                stack.enter_context(patch.object(main, "_auto_sync_loop", AsyncMock()))
                stack.enter_context(patch.object(main, "_entity_steward_loop", AsyncMock()))
                for dependency in (main.graph_store, main.embeddings_store, main.conversations):
                    stack.enter_context(patch.object(dependency, "init", AsyncMock()))
                    stack.enter_context(patch.object(dependency, "close", AsyncMock()))
                for dependency in (main.query_engine, main.extractor, main.classifier, main.strands_orchestrator):
                    stack.enter_context(patch.object(dependency, "close", AsyncMock()))
                stack.enter_context(patch.object(main, "paperless_client", paperless))
                stack.enter_context(patch.object(paperless, "aclose", aclose))
                stack.enter_context(patch.object(main, "_existing_conversation_id", AsyncMock(return_value=str(uuid4()))))
                stack.enter_context(patch.object(main, "_accept_attempt", AsyncMock(return_value=("attempt", []))))
                stack.enter_context(patch.object(main, "_fail_attempt", AsyncMock()))
                stack.enter_context(patch.object(main.conversations, "set_attempt_step", step))
                stack.enter_context(patch.object(main.query_engine, "query_stream", stream))
                async with main.lifespan(main.app):
                    await main.query_stream(main.QueryRequest(
                        question="q", conversation_id=uuid4(), submission_id=uuid4()))
                    async with asyncio.timeout(2):
                        while not reads:
                            await asyncio.sleep(0)
                    await asyncio.sleep(0.05)  # the worker is now blocked in set_attempt_step
        finally:
            stuck.set()
            for read in reads:
                read.cancel()
        self.assertEqual(events, ["stream drained", ("close", True)])
        self.assertTrue(paperless._client is None)

    async def test_post_sync_steward_is_visible_and_holds_mutation_admission_until_drained(self):
        started, release, drained = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def steward(**kwargs):
            started.set()
            try:
                await release.wait()
                return {"status": "completed", "reviewed_count": 1}
            finally:
                drained.set()
        with patch.object(main, "_tasks", {}), patch.object(main, "_schedule_task_cleanup"), \
                patch.object(main, "sync_documents", AsyncMock(return_value={"processed": 1, "errors": 0})), \
                patch.object(main, "invalidate_on_sync", lambda: None), \
                patch.object(main.entity_steward, "run_once", steward):
            await main._run_sync_task()
            await asyncio.wait_for(started.wait(), timeout=1)
            try:
                active = [t for t in main._tasks.values() if t["status"] == "running"]
                self.assertEqual([t["type"] for t in active], ["entity_steward"])
                with self.assertRaises(main.HTTPException):
                    await main._run_sync_task()
                with self.assertRaises(main.HTTPException):
                    async with main._graph_mutation("synthetic-repair"):
                        self.fail("Mutation admitted before Steward drained")
            finally:
                release.set()
                await asyncio.wait_for(drained.wait(), timeout=1)
                await asyncio.sleep(0)
            self.assertTrue(all(t["status"] == "completed" for t in main._tasks.values()))

    async def test_merging_steward_run_holds_admission_and_invalidates_caches_after(self):
        import app.entity_steward as steward_module
        started, release = asyncio.Event(), asyncio.Event()
        invalidations = []
        async def merge(*args, **kwargs):
            started.set()
            await release.wait()
            return {}
        nodes = [{"uuid": "a", "name": "Example, Inc.", "source_doc_ids": [1]},
                 {"uuid": "b", "name": "Example Inc", "source_doc_ids": [2]}]
        graph = SimpleNamespace(
            get_entities_by_type=AsyncMock(side_effect=lambda label: copy.deepcopy(nodes) if label == "Organization" else []),
            get_entity_review_candidates=AsyncMock(return_value=[]))
        resolver = SimpleNamespace(merge_entities=AsyncMock(side_effect=merge), auto_merge_check=AsyncMock(
            return_value={"blocker": "", "primary_uuid": "a", "duplicate_uuid": "b"}))
        agent = SimpleNamespace(review_entity_candidate=AsyncMock(
            return_value={"recommendation": "merge", "confidence": .9, "risk": "low"}))
        with ExitStack() as stack:
            stack.enter_context(patch.object(main, "_tasks", {}))
            stack.enter_context(patch.object(main, "_schedule_task_cleanup"))
            stack.enter_context(patch.object(main, "invalidate_on_sync", lambda: invalidations.append("cleared")))
            for name, value in (("graph_store", graph), ("entity_resolver", resolver), ("strands_orchestrator", agent),
                                ("embeddings_store", SimpleNamespace(get_entity_review_decisions=AsyncMock(return_value=[])))):
                stack.enter_context(patch.object(steward_module, name, value))
            stack.enter_context(patch.object(steward_module.settings, "entity_steward_auto_merge", "on"))
            task_id = await main._run_entity_steward_task(reason="periodic")
            await asyncio.wait_for(started.wait(), timeout=1)
            cleared_before_merge = len(invalidations)
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                    result = await client.post("/entity-review/merge", json={"primary_uuid": "a", "duplicate_uuid": "c"})
                    self.assertEqual(result.status_code, 409)
                with self.assertRaises(main.HTTPException):
                    await main._run_sync_task()
            finally:
                release.set()
            for _ in range(100):
                if main._tasks[task_id]["status"] != "running":
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(main._tasks[task_id]["status"], "completed")
            self.assertEqual(main._tasks[task_id]["result"]["auto_merged"], 1)
            self.assertGreater(len(invalidations), cleared_before_merge)

    async def test_steward_cannot_start_while_ingestion_or_repair_is_running(self):
        for task_type in ("sync", "reindex", "repair"):
            with patch.object(main, "_tasks", {"existing": {"type": task_type, "status": "running"}}):
                with self.assertRaises(main.HTTPException):
                    await main._run_entity_steward_task(reason="periodic")

    async def test_cancel_draining_task_blocks_delete_and_manual_merge(self):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
            with patch.object(main, "_tasks", {"sync": {"status": "cancelling"}}), \
                 patch.object(main.graph_store, "delete_document_graph", AsyncMock()) as delete:
                result = await client.delete("/document/101")
                self.assertEqual(result.status_code, 409)
                result = await client.post("/entity-review/merge", json={"primary_uuid": "a", "duplicate_uuid": "b"})
                self.assertEqual(result.status_code, 409)
                with patch.object(main.entity_resolver, "unmerge_entities", AsyncMock()) as unmerge:
                    result = await client.post("/entity-review/unmerge", json={"merge_id": "m"})
                    self.assertEqual(result.status_code, 409)
                    unmerge.assert_not_awaited()
                with patch.object(main.entity_resolver, "record_decision", AsyncMock()) as decide:
                    result = await client.post("/entity-review/split", json={"left_uuid": "a", "right_uuid": "b"})
                    self.assertEqual(result.status_code, 409)
                    decide.assert_not_awaited()
                delete.assert_not_awaited()

    async def test_inflight_http_mutation_holds_ingestion_admission_and_partial_failure_invalidates(self):
        started, release = asyncio.Event(), asyncio.Event()
        async def fail_graph(doc_id):
            started.set()
            await release.wait()
            raise RuntimeError("synthetic partial failure")
        with patch.object(main, "_tasks", {}), patch.object(main, "_schedule_task_cleanup"), \
             patch.object(main.entity_resolver, "hydrate_review_identities", AsyncMock()), \
             patch.object(main.embeddings_store, "delete_doc_hash", AsyncMock()) as clear_hash, \
             patch.object(main.embeddings_store, "delete_extraction_failure", AsyncMock()), \
             patch.object(main.graph_store, "delete_document_graph", fail_graph), \
             patch("app.pipeline.invalidate_on_sync") as invalidate:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                pending = asyncio.create_task(client.delete("/document/101"))
                await started.wait()
                sync = await client.post("/sync")
                self.assertEqual(sync.status_code, 409)
                clear_hash.assert_awaited_once_with(101)
                release.set()
                failed = await pending
                self.assertEqual(failed.status_code, 500)
                self.assertEqual(invalidate.call_count, 2)
                self.assertTrue(all(t["status"] == "failed" for t in main._tasks.values()))


if __name__ == "__main__":
    unittest.main()
