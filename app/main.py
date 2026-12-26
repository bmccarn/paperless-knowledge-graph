import asyncio
import json
import logging
import uuid
import time
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException, Path, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict, Field
from neo4j.exceptions import DriverError, Neo4jError
from typing import Literal, Optional

from app.config import settings
from app.retry import QUICK_BACKOFF, QuestionDeadlineExceeded, model_client_options, retry_with_backoff
from app.embeddings import embeddings_store
from app.graph import MergeDrift, graph_store, _graph_node_id
from app.identity_review import MAX_SELECTION, hides_pair
from app.pipeline import (
    deferred_extraction_ids, sync_documents, reindex_all, reindex_document, purge_document_index, purge_stale_document,
    report_document_result)
from app.paperless import paperless_client, PaperlessClient
from app.relationship_support import support_records
from app.query import _cache_work, query_engine
from app.classifier import classifier
from app.extractor import extractor
from app.entity_resolver import entity_resolver
from app.entity_decisions import EntityMergeProhibited
from app.entity_steward import entity_steward, SUGGESTION_DECISIONS
from app.cache import get_all_cache_stats, invalidate_on_sync, invalidate_on_sync_async
from app.strands_orchestrator import strands_orchestrator
from app import conversations
from starlette.responses import StreamingResponse

# --- In-memory log buffer & SSE ---
_log_buffer: deque = deque(maxlen=500)
_log_listeners: list[tuple[asyncio.AbstractEventLoop, deque, asyncio.Event]] = []

LOG_LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}


class BufferLogHandler(logging.Handler):
    """Captures log records into the in-memory buffer and notifies SSE listeners."""

    def emit(self, record: logging.LogRecord):
        entry = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": self.format(record),
        }
        _log_buffer.append(entry)
        # Handler.handle serializes writers, including workers outside the event loop.
        # Wake a reader only when its bounded deque goes from empty to nonempty.
        for loop, lines, ready in list(_log_listeners):
            lines.append(entry)
            if len(lines) == 1:
                try:
                    loop.call_soon_threadsafe(ready.set)
                except RuntimeError:
                    pass  # the stream's event loop closed during shutdown


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)

# Install the buffer handler on the root logger (after basicConfig)
_buffer_handler = BufferLogHandler()
_buffer_handler.setLevel(logging.DEBUG)
_buffer_handler.setFormatter(logging.Formatter("%(message)s"))
logging.getLogger().addHandler(_buffer_handler)
logging.getLogger("neo4j.notifications").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# Track background tasks
_tasks: dict[str, dict] = {}
_background_workers: set[asyncio.Task] = set()
_cancel_events: dict[str, asyncio.Event] = {}  # task_id -> cancel event
_last_failed_extraction: dict | None = None
_auto_sync_task: asyncio.Task | None = None
_entity_steward_task: asyncio.Task | None = None
_startup_ready: bool = False
_freshness_cache: dict | None = None
_freshness_cache_at: float = 0.0
_freshness_generation: int = 0  # bumped by every graph change, so an older scan is not stored
_freshness_scan: asyncio.Task | None = None
_freshness_scan_started: float = 0.0
_freshness_scan_generation: int = 0
FRESHNESS_CACHE_TTL_SECONDS = int(os.getenv("FRESHNESS_CACHE_TTL_SECONDS", "60"))
FRESHNESS_SAMPLE_LIMIT = int(os.getenv("FRESHNESS_SAMPLE_LIMIT", "50"))


def _start_background_worker(coro, eager: bool = False):
    """Keep dependency-using workers alive and drain them before shutdown.

    An eager worker runs to its first await before this returns, so a cancel always reaches its handlers."""
    task = asyncio.Task(coro, loop=asyncio.get_running_loop(), eager_start=True) if eager else asyncio.create_task(coro)
    _background_workers.add(task)
    task.add_done_callback(_background_workers.discard)
    return task


def _schedule_task_cleanup(task_id: str, delay: int = 300):
    """Remove a completed task from _tasks after `delay` seconds."""
    async def _cleanup():
        await asyncio.sleep(delay)
        _tasks.pop(task_id, None)
        _cancel_events.pop(task_id, None)
    asyncio.create_task(_cleanup())


def _clear_freshness_cache():
    global _freshness_cache, _freshness_cache_at, _freshness_generation
    _freshness_cache = None
    _freshness_cache_at = 0.0
    _freshness_generation += 1


def _make_progress_callback(task_id: str):
    """Create a progress callback that updates _tasks[task_id] in place."""
    active = {}

    def callback(event: str, data: dict):
        global _last_failed_extraction

        task = _tasks.get(task_id)
        if not task:
            return

        if event == "init":
            task["total_docs"] = data["total_docs"]

        elif event == "current":
            active[data["doc_id"]] = data["title"]
            task["current_doc"] = data["title"]

        elif event == "result":
            result = data
            active.pop(result["doc_id"], None)
            task["current_doc"] = next(reversed(active.values()), "")
            # Update counters
            if result.get("status") == "processed":
                task["processed"] = task.get("processed", 0) + 1
                if _last_failed_extraction and _last_failed_extraction.get("doc_id") == result.get("doc_id"):
                    _last_failed_extraction = None
            elif result.get("status") == "skipped":
                task["skipped"] = task.get("skipped", 0) + 1
                if (result.get("reason") in {"unchanged", "configured skip tag present"}
                        and _last_failed_extraction and _last_failed_extraction.get("doc_id") == result.get("doc_id")):
                    _last_failed_extraction = None
            elif result.get("status") == "error":
                task["errors"] = task.get("errors", 0) + 1

            # Timing
            started = task.get("_start_time", time.time())
            elapsed = time.time() - started
            task["elapsed_seconds"] = round(elapsed, 1)
            done = task.get("processed", 0) + task.get("skipped", 0) + task.get("errors", 0)
            total = task.get("total_docs", 0)
            if done > 0 and elapsed > 0:
                task["docs_per_minute"] = round(done / (elapsed / 60), 1)
                remaining = total - done
                secs_per_doc = elapsed / done
                task["estimated_remaining_seconds"] = round(remaining * secs_per_doc, 1)
            else:
                task["docs_per_minute"] = 0
                task["estimated_remaining_seconds"] = 0

            # Recent results (last 10)
            recent_entry = {"doc_id": result.get("doc_id"), "title": result["title"], "status": result.get("status")}
            if result.get("status") == "processed":
                recent_entry["entities"] = result.get("entities_extracted", 0)
                recent_entry["relationships"] = result["relationships"]
            elif result.get("status") == "error":
                recent_entry["error"] = result.get("error", "")
                _last_failed_extraction = {
                    "doc_id": result.get("doc_id"),
                    "title": result["title"],
                    "error": result.get("error", ""),
                    "task_id": task_id,
                    "at": datetime.now(timezone.utc).isoformat(),
                }
            recent = task.get("recent_results", [])
            recent.append(recent_entry)
            task["recent_results"] = recent[-10:]

    return callback


def _parse_timestamp(value: str | None) -> datetime | None:
    try:
        return datetime.fromisoformat(value).astimezone(timezone.utc) if value else None
    except ValueError:
        return None


def _sample_document_refs(ids: set[int], docs_by_id: dict[int, dict]) -> list[dict]:
    return [
        {"id": doc_id, "title": docs_by_id.get(doc_id, {}).get("title"), "modified": docs_by_id.get(doc_id, {}).get("modified")}
        for doc_id in sorted(ids)[:FRESHNESS_SAMPLE_LIMIT]
    ]


def _sample_ids(ids: set[int]) -> list[int]:
    return sorted(ids)[:FRESHNESS_SAMPLE_LIMIT]


def _freshness_repair_targets(drift: dict) -> tuple[list[int], list[int]]:
    """Repair the sampled IDs of every drift category: each category contributes up to sample_limit."""
    reindex = {ref["id"] for key in ("missing_from_graph", "missing_embeddings", "missing_hashes", "changed_since_index")
               for ref in drift[key]}
    delete = {doc_id for key in ("extra_in_graph", "extra_embeddings", "extra_hashes") for doc_id in drift[key]} - reindex
    return sorted(reindex), sorted(delete)


def _aged_snapshot(snapshot: dict, scanned_at: float) -> dict:
    age = time.monotonic() - scanned_at
    return {**snapshot, "age_seconds": round(age, 1), "refresh_due": age >= FRESHNESS_CACHE_TTL_SECONDS}


async def _freshness_snapshot(force: bool = False, *, any_age: bool = False) -> dict:
    """Return the freshness snapshot, scanning Paperless only when none is usable.

    A snapshot is usable for FRESHNESS_CACHE_TTL_SECONDS, or for any age with `any_age`, which
    /status passes so that polling never lists Paperless after the first snapshot. A graph change
    or `force` makes the next read scan. Callers share one scan, but a forced read never accepts a
    scan that began before it asked: that scan may predate the change the caller wants to see.
    """
    global _freshness_scan, _freshness_scan_started, _freshness_scan_generation

    requested = time.monotonic()
    while True:
        if (
            not force
            and _freshness_cache is not None
            and (any_age or requested - _freshness_cache_at < FRESHNESS_CACHE_TTL_SECONDS)
        ):
            return _aged_snapshot(_freshness_cache, _freshness_cache_at)
        scan = _freshness_scan
        if scan is None or scan.done():
            _freshness_scan_started = time.monotonic()
            _freshness_scan_generation = _freshness_generation
            scan = _freshness_scan = asyncio.create_task(_scan_freshness())
            scan.add_done_callback(_end_freshness_scan)
        elif _freshness_scan_generation != _freshness_generation or (force and _freshness_scan_started < requested):
            await asyncio.wait([scan])
            continue
        # The scan outlives a caller that disconnects, so the callers that remain still get it.
        snapshot, scanned_at = await asyncio.shield(scan)
        return _aged_snapshot(snapshot, scanned_at)


def _end_freshness_scan(scan: asyncio.Task):
    global _freshness_scan
    if _freshness_scan is scan:
        _freshness_scan = None
    if not scan.cancelled():
        scan.exception()  # retrieved here so a scan whose callers all left logs no warning


async def _scan_freshness() -> tuple[dict, float]:
    """Compare Paperless source state with the indexed knowledge graph."""
    global _freshness_cache, _freshness_cache_at

    generation = _freshness_generation
    now = time.monotonic()
    checked_at = datetime.now(timezone.utc).isoformat()  # the scan's start, like `now`, which ages the snapshot
    skip_tag_ids = await paperless_client.get_skip_tag_ids(refresh=True)
    paperless_docs_list = await paperless_client.get_all_documents(page_size=100)
    indexable_docs_list, held_docs_list = paperless_client.partition_indexable_documents(
        paperless_docs_list,
        skip_tag_ids,
    )
    all_docs_by_id = {int(doc["id"]): doc for doc in paperless_docs_list if doc.get("id") is not None}
    docs_by_id = {int(doc["id"]): doc for doc in indexable_docs_list if doc.get("id") is not None}
    paperless_ids = set(docs_by_id.keys())
    held_ids = {int(doc["id"]) for doc in held_docs_list if doc.get("id") is not None}
    latest = indexable_docs_list[0] if indexable_docs_list else None
    counts = await graph_store.get_counts()
    graph_ids = {int(doc_id) for doc_id in await graph_store.get_all_document_ids()}
    embedding_ids = await embeddings_store.get_document_embedding_ids()
    hash_ids = await embeddings_store.get_document_hash_ids()
    fingerprints = await embeddings_store.get_ingestion_fingerprints()
    changed_since_index = {doc_id for doc_id, doc in docs_by_id.items()
                           if fingerprints.get(doc_id) != PaperlessClient.ingestion_fingerprint(doc)}
    deferred_failures = deferred_extraction_ids(await embeddings_store.get_extraction_failures(), docs_by_id)
    last_sync = await embeddings_store.get_last_sync()
    indexed_docs = counts.get("documents", 0)
    paperless_docs = len(paperless_ids)

    missing_from_graph = paperless_ids - graph_ids
    extra_in_graph = graph_ids - paperless_ids
    missing_embeddings = paperless_ids - embedding_ids
    extra_embeddings = embedding_ids - paperless_ids
    missing_hashes = paperless_ids - hash_ids
    extra_hashes = hash_ids - paperless_ids
    # Per-document fingerprints include the indexed source and metadata. A
    # completed targeted repair can be newer than the full-sync watermark.
    reindex_ids = missing_from_graph | missing_embeddings | missing_hashes | changed_since_index
    delete_ids = (extra_in_graph | extra_embeddings | extra_hashes) - reindex_ids

    latest_modified = latest.get("modified") if latest else None
    latest_dt = _parse_timestamp(latest_modified)
    last_sync_dt = last_sync.astimezone(timezone.utc) if last_sync else None
    modified_after_last_sync: set[int] = set()
    if last_sync_dt:
        for doc_id, doc in docs_by_id.items():
            modified_dt = _parse_timestamp(doc.get("modified"))
            if modified_dt and modified_dt > last_sync_dt:
                modified_after_last_sync.add(doc_id)
    elif paperless_ids:
        modified_after_last_sync = set(paperless_ids)

    stale = bool(reindex_ids or delete_ids)
    if latest_modified and not latest_dt:
        stale = True

    snapshot = {
        "stale": stale,
        "checked_at": checked_at,
        "paperless_documents": paperless_docs,
        "paperless_total_documents": len(paperless_docs_list),
        "skip_tag_documents": len(held_ids),
        "indexed_documents": indexed_docs,
        "docs_with_embeddings": len(embedding_ids),
        "hashed_documents": len(hash_ids),
        "missing_documents": len(missing_from_graph),
        "extra_documents": len(extra_in_graph),
        "missing_embedding_documents": len(missing_embeddings),
        "extra_embedding_documents": len(extra_embeddings),
        "missing_hash_documents": len(missing_hashes),
        "deferred_failure_documents": len(deferred_failures),
        "extra_hash_documents": len(extra_hashes),
        "modified_after_last_sync_documents": len(modified_after_last_sync),
        "changed_since_index_documents": len(changed_since_index),
        "exact_id_check": True,
        "drift": {
            "sample_limit": FRESHNESS_SAMPLE_LIMIT,
            "missing_from_graph": _sample_document_refs(missing_from_graph, docs_by_id),
            "extra_in_graph": _sample_ids(extra_in_graph),
            "missing_embeddings": _sample_document_refs(missing_embeddings, docs_by_id),
            "extra_embeddings": _sample_ids(extra_embeddings),
            "missing_hashes": _sample_document_refs(missing_hashes, docs_by_id),
            "extra_hashes": _sample_ids(extra_hashes),
            "modified_after_last_sync": _sample_document_refs(modified_after_last_sync, docs_by_id),
            "changed_since_index": _sample_document_refs(changed_since_index, docs_by_id),
            "held_by_skip_tag": _sample_document_refs(held_ids, all_docs_by_id),
            "deferred_failures": _sample_document_refs(deferred_failures, docs_by_id),
        },
        "last_sync": last_sync.isoformat() if last_sync else None,
        "latest_paperless_modified": latest_modified,
        "latest_paperless_id": latest.get("id") if latest else None,
        "latest_paperless_title": latest.get("title") if latest else None,
        "last_failed_extraction": _last_failed_extraction,
    }

    if generation == _freshness_generation:
        _freshness_cache = snapshot
        _freshness_cache_at = now
    return snapshot, now


@asynccontextmanager
async def _graph_mutation(task_type: str):
    """Single-process admission shared with ingestion's task registry."""
    if entity_steward.running or any(t.get("status") in {"running", "cancelling"} for t in _tasks.values()):
        raise HTTPException(status_code=409, detail="A graph task is still running; wait for it to finish.")
    task_id = str(uuid.uuid4())
    _tasks[task_id] = {"status": "running", "type": task_type, "started": datetime.now(timezone.utc).isoformat()}
    try:
        yield
        _tasks[task_id]["status"] = "completed"
    except BaseException:
        _tasks[task_id]["status"] = "failed"
        raise
    finally:
        _schedule_task_cleanup(task_id)


def _start_task(task_type: str, work, *, cancellable: bool = True, **fields) -> str:
    """Admit one graph task and run `work(task, progress_cb, cancel_event) -> result` in the background."""
    if entity_steward.running or any(t["status"] in {"running", "cancelling"} for t in _tasks.values()):
        raise HTTPException(status_code=409, detail="A task is already running. Cancel it first or wait for it to finish.")

    task_id = str(uuid.uuid4())
    task = _tasks[task_id] = {
        "status": "running",
        "type": task_type,
        "started": datetime.now(timezone.utc).isoformat(),
        "_start_time": time.time(),
        "total_docs": 0,
        "processed": 0,
        "skipped": 0,
        "errors": 0,
        "current_doc": "",
        "elapsed_seconds": 0,
        "docs_per_minute": 0,
        "estimated_remaining_seconds": 0,
        "recent_results": [],
        **fields,
    }
    cancel_event = asyncio.Event()
    if cancellable:
        _cancel_events[task_id] = cancel_event
    progress_cb = _make_progress_callback(task_id)

    async def _run():
        try:
            await asyncio.to_thread(invalidate_on_sync)
            result = await work(task, progress_cb, cancel_event)
            if task["status"] != "completed":
                task["status"] = "cancelled" if cancel_event.is_set() else ("failed" if result.get("errors") else "completed")
            task["result"] = result
        except asyncio.CancelledError:
            task["status"] = "cancelled"
            raise
        except Exception as e:
            logger.error("%s task %s failed: %s", task_type, task_id, e, exc_info=True)
            task["status"] = "failed"
            task["error"] = str(e)
        finally:
            task["current_doc"] = ""
            task["elapsed_seconds"] = round(time.time() - task["_start_time"], 1)
            task["estimated_remaining_seconds"] = 0
            await asyncio.to_thread(invalidate_on_sync)
            _clear_freshness_cache()
            _schedule_task_cleanup(task_id)

    _start_background_worker(_run())
    return task_id


async def _run_sync_task(task_type: str = "sync") -> str:
    async def work(task, progress_cb, cancel_event):
        result = await sync_documents(progress_callback=progress_cb, cancel_event=cancel_event)
        if not cancel_event.is_set() and not result.get("errors"):
            # Release the admission slot so the post-sync steward pass can start.
            task["status"] = "completed"
            _clear_freshness_cache()
            task["steward_task_id"] = await _run_entity_steward_task(
                limit=settings.entity_steward_candidate_limit, reason="post-sync")
        return result

    return _start_task(task_type, work)


async def _run_entity_steward_task(limit: int = 75, reason: str = "manual", focus_uuid: str | None = None) -> str:
    async def work(task, progress_cb, cancel_event):
        result = await entity_steward.run_once(reason=reason, limit=limit, focus_uuid=focus_uuid)
        task["reviewed_count"] = result.get("reviewed_count", 0)
        return result

    return _start_task("entity_steward", work, cancellable=False, reason=reason, limit=limit, reviewed_count=0,
                       current_doc="Reviewing entity candidates")


async def _run_reindex_documents_task(
    doc_ids: list[int],
    *,
    task_type: str,
    message: str,
    delete_ids: list[int] | None = None,
    held_ids: set[int] | None = None,
) -> tuple[str, str]:
    doc_ids = sorted({int(doc_id) for doc_id in doc_ids})
    doc_id_set = set(doc_ids)
    delete_ids = sorted({int(doc_id) for doc_id in (delete_ids or []) if int(doc_id) not in doc_id_set})
    total_docs = len(doc_ids) + len(delete_ids)
    if total_docs == 0:
        return "", "No drift to repair"

    async def work(task, progress_cb, cancel_event):
        progress_cb("init", {"total_docs": total_docs})
        results = []
        for doc_id, deleting in [(d, True) for d in delete_ids] + [(d, False) for d in doc_ids]:
            title = f"Removing stale document #{doc_id}" if deleting else f"Reindexing document #{doc_id}"
            if cancel_event.is_set():
                result = {"doc_id": doc_id, "status": "skipped", "reason": "cancelled"}
            elif deleting:
                progress_cb("current", {"doc_id": doc_id, "title": title})
                try:
                    result = await purge_stale_document(doc_id, held=doc_id in (held_ids or set()))
                except Exception as e:
                    logger.error("Failed to remove stale drift doc %s: %s", doc_id, e, exc_info=True)
                    result = {"doc_id": doc_id, "status": "error", "error": str(e)}
            else:
                progress_cb("current", {"doc_id": doc_id, "title": title})
                try:
                    result = await reindex_document(doc_id)
                except Exception as e:
                    logger.error("Failed to reindex document %s: %s", doc_id, e, exc_info=True)
                    result = {"doc_id": doc_id, "status": "error", "error": str(e)}
            report_document_result(progress_cb, result, title)
            results.append(result)

        # A targeted repair does not inspect all source modifications and
        # cannot establish a new corpus-wide incremental checkpoint.
        elapsed = time.time() - task["_start_time"]
        processed = [r["doc_id"] for r in results if r.get("status") == "processed"]
        errors = sum(1 for r in results if r.get("status") == "error")
        docs_per_minute = round(len(processed) / (elapsed / 60), 1) if elapsed > 0 and processed else 0
        task["docs_per_minute"] = docs_per_minute
        if errors:
            task["error"] = f"{errors} document(s) failed"
        return {
            "total": total_docs,
            "processed": len(processed),
            "skipped": sum(1 for r in results if r.get("status") == "skipped"),
            "errors": errors,
            "reindexed": [d for d in processed if d in doc_id_set],
            "deleted": [d for d in processed if d not in doc_id_set],
            "elapsed_seconds": round(elapsed, 1),
            "docs_per_minute": docs_per_minute,
            "results": results,
        }

    task_id = _start_task(task_type, work, total_docs=total_docs, target_doc_ids=doc_ids, delete_doc_ids=delete_ids)
    return task_id, message

async def _auto_sync_loop():
    interval = max(settings.auto_sync_interval_minutes, 0)
    if interval <= 0:
        return

    logger.info("Auto sync enabled: every %s minutes", interval)
    while True:
        await asyncio.sleep(interval * 60)
        if any(t["status"] in {"running", "cancelling"} for t in _tasks.values()):
            logger.info("Auto sync skipped because a task is already running")
            continue
        try:
            await _run_sync_task(task_type="scheduled-sync")
        except Exception as e:
            logger.error("Auto sync failed to start: %s", e)


async def _entity_steward_loop():
    interval = max(settings.entity_steward_interval_minutes, 0)
    if interval <= 0:
        logger.info("Entity steward periodic loop disabled")
        return

    logger.info("Entity steward enabled: every %s minutes", interval)
    await asyncio.sleep(min(300, interval * 60))
    while True:
        try:
            await _run_entity_steward_task(limit=settings.entity_steward_candidate_limit, reason="periodic")
        except HTTPException as e:
            if e.status_code != 409:
                raise
            logger.info("Periodic entity steward skipped while another graph task is active")
        except Exception as e:
            logger.error("Entity steward periodic run failed: %s", e, exc_info=True)
        await asyncio.sleep(interval * 60)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _auto_sync_task, _entity_steward_task, _startup_ready
    logger.info("Starting up...")
    await graph_store.init()
    await embeddings_store.init()
    await conversations.init()
    _auto_sync_task = asyncio.create_task(_auto_sync_loop())
    _entity_steward_task = asyncio.create_task(_entity_steward_loop())
    _startup_ready = True
    logger.info("Startup complete")
    try:
        yield
    finally:
        logger.info("Shutting down...")
        _startup_ready = False
        if _auto_sync_task:
            _auto_sync_task.cancel()
        if _entity_steward_task:
            _entity_steward_task.cancel()
        background_tasks = [task for task in (_auto_sync_task, _entity_steward_task) if task]
        if background_tasks:
            await asyncio.gather(*background_tasks, return_exceptions=True)
        # A freshness scan outlives its callers and reads Paperless, so it stops before the client closes.
        if _freshness_scan:
            _freshness_scan.cancel()
            await asyncio.gather(_freshness_scan, return_exceptions=True)
        # Schedulers are stopped first, so no new graph workers can be admitted.
        workers = list(_background_workers)
        for worker in workers:
            worker.cancel()
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
        if _cache_work:  # cache cleanups that outlived their cancelled questions
            await asyncio.gather(*_cache_work, return_exceptions=True)
        await query_engine.close()
        await extractor.close()
        await classifier.close()
        await paperless_client.aclose()
        await strands_orchestrator.close()
        await graph_store.close()
        await embeddings_store.close()
        await conversations.close()


app = FastAPI(
    title="Paperless Knowledge Graph",
    description="Knowledge graph extraction and query system for Paperless-ngx documents",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class QueryRequest(BaseModel):
    question: str
    conversation_id: Optional[uuid.UUID] = None
    model: Optional[str] = None
    mode: str = "strict"
    # Optional and additive: a client-chosen ID makes this Ask a tracked attempt.
    submission_id: Optional[uuid.UUID] = None
    # A tracked retry of this failed or interrupted attempt: it runs that attempt's saved question, mode and model.
    retry_of: Optional[uuid.UUID] = None


class TaskResponse(BaseModel):
    task_id: str
    status: str
    message: str


class DocumentFeedbackRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    reason: str = Field("extraction_wrong", min_length=1, max_length=200)
    note: str = Field("", max_length=4000)


class DocumentFeedbackResolutionRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    resolution: Literal["reindexed_and_reviewed", "dismissed_after_review"]
    note: str = Field(min_length=1, max_length=4000)


class EntityDecisionRequest(BaseModel):
    left_uuid: str
    right_uuid: str
    note: str = ""


class EntityMergeRequest(BaseModel):
    primary_uuid: str
    duplicate_uuid: str


class IdentitySelection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    primary_uuid: str = Field(min_length=1, max_length=200)
    duplicate_uuids: list[str] = Field(min_length=1, max_length=MAX_SELECTION - 1)


class ReviewedSelection(IdentitySelection):
    version: str = Field(pattern="^[a-f0-9]{64}$")


class AliasEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    node_uuid: str = Field(min_length=1, max_length=200)
    version: str = Field(pattern="^[a-f0-9]{64}$")
    action: Literal["confirm", "remove", "undo"]
    alias: str = Field(default="", max_length=256)
    review_id: str = Field(default="", max_length=100)


class EntityUnmergeRequest(BaseModel):
    merge_id: str
    note: str = ""


@app.get("/config")
async def get_config():
    return {"paperless_url": settings.effective_paperless_external_url}


# --- Health & Status ---

@app.get("/readyz")
async def readyz():
    """Cheap Kubernetes readiness endpoint."""
    if not _startup_ready:
        raise HTTPException(status_code=503, detail="Application startup is not complete")
    return {"status": "ready"}


@app.get("/status")
async def status():
    try:
        counts = await graph_store.get_counts()
        last_sync = await embeddings_store.get_last_sync()
        doc_embed_count = await embeddings_store.get_embedding_count()
        ent_embed_count = await embeddings_store.get_entity_embedding_count()
        docs_w_embeds = await embeddings_store.get_docs_with_embeddings_count()
        cache_stats = await asyncio.to_thread(get_all_cache_stats)
        return {
            "status": "healthy",
            "graph": counts,
            "embeddings": {
                "document_chunks": doc_embed_count,
                "entity_embeddings": ent_embed_count,
                "docs_with_embeddings": docs_w_embeds,
            },
            "last_sync": last_sync.isoformat() if last_sync else None,
            "paperless_url": settings.effective_paperless_external_url,
            "active_tasks": {tid: {"status": t["status"], "type": t.get("type", "unknown")} for tid, t in _tasks.items()},
            "entity_steward": {"running": entity_steward.running},
            "cache": cache_stats,
            "freshness": await _freshness_snapshot(any_age=True),
        }
    except Exception as e:
        return {"status": "degraded", "error": str(e)}


@app.get("/freshness")
async def freshness(force: bool = False):
    return await _freshness_snapshot(force=force)


@app.get("/health")
async def health():
    """Detailed component health check."""
    components = {}

    # Neo4j
    try:
        components["neo4j"] = await graph_store.check_health()
    except Exception as e:
        components["neo4j"] = {"status": "unhealthy", "error": str(e)}

    # pgvector
    try:
        count = await embeddings_store.get_embedding_count()
        components["pgvector"] = {"status": "healthy", "embedding_count": count}
    except Exception as e:
        components["pgvector"] = {"status": "unhealthy", "error": str(e)}

    # LiteLLM (LLM + embeddings gateway)
    try:
        from openai import AsyncOpenAI
        async with AsyncOpenAI(base_url=settings.litellm_url, api_key=settings.litellm_api_key,
                               **model_client_options()) as client:
            response = await retry_with_backoff(lambda: client.chat.completions.create(
                model=settings.gemini_model,
                messages=[{"role": "user", "content": "Say 'ok'"}],
                max_tokens=5,
            ), max_retries=2, operation="health_litellm", redact=True, **QUICK_BACKOFF)
        components["litellm"] = {"status": "healthy"} if response.choices else {"status": "degraded"}
    except Exception as e:
        components["litellm"] = {"status": "unhealthy", "error": str(e)}

    # Cache
    components["cache"] = await asyncio.to_thread(get_all_cache_stats)
    components["strands"] = strands_orchestrator.status

    overall = "healthy"
    for key, comp in components.items():
        if key == "cache":
            continue
        if isinstance(comp, dict) and comp.get("status") == "unhealthy":
            overall = "unhealthy"
            break
        elif isinstance(comp, dict) and comp.get("status") == "degraded":
            overall = "degraded"

    return {"status": overall, "components": components}


@app.get("/ops/guardrails")
async def ops_guardrails(
    max_sync_age_hours: int = 24,
    allowed_doc_drift: int = 0,
    force: bool = False,
    check_model: bool = True,
    check_logs: bool = True,
):
    """Machine-readable guardrail checks for monitoring."""
    alerts = []
    last_sync = await embeddings_store.get_last_sync()
    health_status = await health() if check_model else None
    freshness_snapshot = None

    if last_sync:
        age_hours = (datetime.now(timezone.utc) - last_sync.astimezone(timezone.utc)).total_seconds() / 3600
    else:
        age_hours = None
        alerts.append({"type": "sync_never_ran", "severity": "warning", "message": "Knowledge graph has never synced"})

    if age_hours is not None and age_hours > max_sync_age_hours:
        alerts.append({
            "type": "sync_stale",
            "severity": "warning",
            "message": f"Last sync is {age_hours:.1f} hours old",
        })

    try:
        freshness_snapshot = await _freshness_snapshot(force=force)
        drift = int(freshness_snapshot.get("paperless_documents", 0)) - int(freshness_snapshot.get("indexed_documents", 0))
        graph_drift = int(freshness_snapshot.get("missing_documents", 0)) + int(freshness_snapshot.get("extra_documents", 0))
        if graph_drift > allowed_doc_drift:
            alerts.append({
                "type": "doc_id_drift",
                "severity": "warning",
                "message": (
                    f"Paperless/graph ID drift: {freshness_snapshot.get('missing_documents', 0)} "
                    f"missing from graph, {freshness_snapshot.get('extra_documents', 0)} extra in graph"
                ),
                "details": {
                    "missing_from_graph": freshness_snapshot.get("drift", {}).get("missing_from_graph", []),
                    "extra_in_graph": freshness_snapshot.get("drift", {}).get("extra_in_graph", []),
                },
            })
        vector_drift = (
            int(freshness_snapshot.get("missing_embedding_documents", 0))
            + int(freshness_snapshot.get("extra_embedding_documents", 0))
            + int(freshness_snapshot.get("missing_hash_documents", 0))
            + int(freshness_snapshot.get("extra_hash_documents", 0))
        )
        if vector_drift:
            alerts.append({
                "type": "vector_hash_id_drift",
                "severity": "warning",
                "message": (
                    f"Vector/hash drift: {freshness_snapshot.get('missing_embedding_documents', 0)} "
                    f"missing embeddings, {freshness_snapshot.get('missing_hash_documents', 0)} missing hashes"
                ),
                "details": {
                    "missing_embeddings": freshness_snapshot.get("drift", {}).get("missing_embeddings", []),
                    "extra_embeddings": freshness_snapshot.get("drift", {}).get("extra_embeddings", []),
                    "missing_hashes": freshness_snapshot.get("drift", {}).get("missing_hashes", []),
                    "extra_hashes": freshness_snapshot.get("drift", {}).get("extra_hashes", []),
                },
            })
    except Exception as e:
        drift = None
        alerts.append({"type": "paperless_unreachable", "severity": "critical", "message": str(e)})

    if check_model and health_status:
        litellm_status = health_status.get("components", {}).get("litellm", {}).get("status")
        if litellm_status != "healthy":
            alerts.append({
                "type": "model_route_health",
                "severity": "critical",
                "message": f"LiteLLM health is {litellm_status or 'unknown'}",
            })

    if check_logs:
        error_logs = [
            line for line in list(_log_buffer)[-200:]
            if line.get("level") == "ERROR" or "confidence=0." in line.get("message", "")
        ]
        if error_logs:
            alerts.append({
                "type": "recent_extraction_or_runtime_errors",
                "severity": "warning",
                "message": f"{len(error_logs)} recent error/low-confidence log lines",
            })

    return {
        "status": "ok" if not alerts else "alerting",
        "alerts": alerts,
        "last_sync": last_sync.isoformat() if last_sync else None,
        "sync_age_hours": round(age_hours, 2) if age_hours is not None else None,
        "graph_documents": freshness_snapshot.get("indexed_documents", 0) if freshness_snapshot else None,
        "paperless": {
            "count": freshness_snapshot.get("paperless_documents", 0),
            "latest_id": freshness_snapshot.get("latest_paperless_id"),
            "latest_title": freshness_snapshot.get("latest_paperless_title"),
            "latest_modified": freshness_snapshot.get("latest_paperless_modified"),
        } if freshness_snapshot else None,
        "document_drift": drift,
        "freshness": freshness_snapshot,
    }


# --- Sync & Reindex ---

@app.post("/sync", response_model=TaskResponse)
async def sync():
    task_id = await _run_sync_task()
    return TaskResponse(task_id=task_id, status="started", message="Sync started in background")


@app.post("/reindex", response_model=TaskResponse)
async def reindex():
    async def work(task, progress_cb, cancel_event):
        return await reindex_all(progress_callback=progress_cb, cancel_event=cancel_event)

    task_id = _start_task("reindex", work)
    return TaskResponse(task_id=task_id, status="started", message="Full reindex started in background")


@app.post("/reindex/{doc_id}", response_model=TaskResponse)
async def reindex_single(doc_id: int):
    task_id, message = await _run_reindex_documents_task(
        [doc_id],
        task_type="reindex-document",
        message=f"Document {doc_id} reindex started in background",
    )
    return TaskResponse(task_id=task_id, status="started", message=message)


@app.post("/freshness/repair", response_model=TaskResponse)
async def repair_freshness_drift():
    drift = (await _freshness_snapshot(force=True))["drift"]
    reindex_ids, delete_ids = _freshness_repair_targets(drift)
    task_id, message = await _run_reindex_documents_task(
        reindex_ids,
        delete_ids=delete_ids,
        held_ids={ref["id"] for ref in drift["held_by_skip_tag"]},
        task_type="repair-drift",
        message=f"Repair drift started: {len(reindex_ids)} reindex, {len(delete_ids)} cleanup",
    )
    if not task_id:
        return TaskResponse(task_id="", status="noop", message=message)
    return TaskResponse(task_id=task_id, status="started", message=message)


@app.get("/document/{doc_id}/detail")
async def document_detail(doc_id: int):
    """Full inspection payload for one Paperless document."""
    try:
        paperless_doc = await paperless_client.get_document(doc_id)
        graph_detail = await graph_store.get_document_detail_graph(doc_id)
        chunks = await embeddings_store.get_document_chunks(doc_id)
        processing = await embeddings_store.get_document_processing_status(doc_id)
        feedback = await embeddings_store.get_document_feedback(doc_id)
        return {
            "paperless": paperless_doc,
            "graph": graph_detail,
            "chunks": chunks,
            "processing": processing,
            "feedback": feedback,
        }
    except Exception as exc:
        if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Document not found.") from exc
        # No exception text or traceback: the Logs page shows this buffer to readers.
        logger.warning("Document %s detail failed", doc_id)
        raise HTTPException(status_code=500, detail="The document could not be loaded. Please try again.") from exc


@app.post("/document/{doc_id}/feedback")
async def document_feedback(req: DocumentFeedbackRequest, doc_id: int = Path(ge=1)):
    """Record that a document extraction needs human review."""
    try:
        result = await embeddings_store.add_document_feedback(doc_id, req.reason, req.note)
        await invalidate_on_sync_async()
        logger.warning("Document %s marked for extraction review: %s", doc_id, req.reason)
        return {"status": "recorded", "feedback": result}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/document/{doc_id}/feedback")
async def get_document_feedback(doc_id: int):
    rows = await embeddings_store.get_document_feedback(doc_id)
    return {"feedback": rows, "open_count": sum(row["status"] == "open" for row in rows)}


@app.post("/document/{doc_id}/feedback/{feedback_id}/resolve")
async def resolve_document_feedback(feedback_id: int, req: DocumentFeedbackResolutionRequest, doc_id: int = Path(ge=1)):
    reports = await embeddings_store.get_document_feedback(doc_id)
    report = next((row for row in reports if row["id"] == feedback_id), None)
    if not report:
        raise HTTPException(status_code=404, detail="Review report not found for this document")
    if report["status"] != "open":
        raise HTTPException(status_code=409, detail="Review report has already been resolved")
    processing = await embeddings_store.get_document_processing_status(doc_id)
    if req.resolution == "reindexed_and_reviewed":
        processed_at = processing.get("processed_at")
        processed_at = datetime.fromisoformat(processed_at) if isinstance(processed_at, str) else processed_at
        created_at = report["created_at"]
        created_at = datetime.fromisoformat(created_at) if isinstance(created_at, str) else created_at
        # document_hashes.processed_at is a legacy timestamp without time zone.
        if processed_at and processed_at.tzinfo is None:
            processed_at = processed_at.replace(tzinfo=timezone.utc)
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)
        if not processing.get("processed") or not processing.get("content_hash") or not processed_at or processed_at <= created_at:
            raise HTTPException(status_code=409, detail="Complete a successful reindex after this report, inspect the result, then resolve it")
    resolved = await embeddings_store.resolve_document_feedback(
        doc_id, feedback_id, req.resolution, req.note, processing.get("content_hash"))
    if not resolved:
        raise HTTPException(status_code=409, detail="Review report changed while it was being resolved")
    await invalidate_on_sync_async()
    return {"status": "resolved", "feedback": resolved}


@app.delete("/document/{doc_id}")
async def delete_document(doc_id: int):
    async with _graph_mutation("delete-document"):
        try:
            await purge_document_index(doc_id)
            return {"status": "deleted", "doc_id": doc_id}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e)) from e
        finally:
            _clear_freshness_cache()

@app.get("/task/{task_id}")
async def get_task(task_id: str):
    task = _tasks.get(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    # Return a copy without internal fields
    return {k: v for k, v in task.items() if not k.startswith("_")}




# --- Conversations ---

class ConversationCreate(BaseModel):
    title: str = "New conversation"

class ConversationRename(BaseModel):
    title: str

@app.get("/conversations")
async def list_conversations(limit: int = 50, offset: int = 0):
    return await conversations.list_conversations(limit=limit, offset=offset)

@app.post("/conversations")
async def create_conversation(req: ConversationCreate):
    return await conversations.create_conversation(title=req.title)

@app.get("/conversations/{conv_id}")
async def get_conversation(conv_id: str):
    conv = await conversations.get_conversation(conv_id)
    if not conv:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return conv

@app.patch("/conversations/{conv_id}")
async def rename_conversation(conv_id: str, req: ConversationRename):
    result = await conversations.rename_conversation(conv_id, req.title)
    if not result:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return result

@app.get("/conversations/{conv_id}/status")
async def conversation_status(conv_id: uuid.UUID, attempt_id: Optional[uuid.UUID] = None):
    """Read-only status of this conversation's latest (or named) Ask attempt."""
    status = await conversations.get_attempt_status(str(conv_id), attempt_id)
    if status is None:
        raise HTTPException(status_code=404, detail="Ask attempt not found")
    return status

@app.delete("/conversations/{conv_id}")
async def delete_conversation(conv_id: str):
    ok = await conversations.delete_conversation(conv_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return {"status": "deleted"}


class GenerateTitleRequest(BaseModel):
    message: str


@app.post("/generate-title")
async def generate_title(req: GenerateTitleRequest):
    """Generate a short, descriptive chat title from the user's message."""
    title = await conversations._generate_title(req.message)
    return {"title": title}

# --- Query ---

@app.post("/task/{task_id}/cancel")
async def cancel_task(task_id: str):
    """Request cancellation; admitted writers retain the slot until drained."""
    cancel_event = _cancel_events.get(task_id)
    task = _tasks.get(task_id)
    if not cancel_event or not task or task.get("status") not in {"running", "cancelling"}:
        raise HTTPException(status_code=404, detail="Task not found or already completed")
    cancel_event.set()
    task["status"] = "cancelling"
    return {"status": "cancelling", "task_id": task_id}



@app.get("/models")
async def list_models():
    """List available chat models from LiteLLM."""
    import httpx

    base_url = settings.litellm_url.rstrip("/")
    headers = {"Authorization": f"Bearer {settings.litellm_api_key}"}
    errors: list[str] = []
    async with httpx.AsyncClient() as client:
        for path, keys in (("/v1/models", ("id", "model_name", "model")), ("/model/info", ("model_name", "id", "model"))):
            try:
                resp = await client.get(f"{base_url}{path}", headers=headers, timeout=10)
                resp.raise_for_status()
                models = _chat_models(resp.json(), keys)
                if models:
                    return {"models": models, "default": settings.gemini_model}
                errors.append(f"{path}: no chat models")
            except Exception as e:
                errors.append(f"{path}: {e}")

    logger.error(f"Failed to list models from LiteLLM; using configured default. Details: {'; '.join(errors)}")
    return {"models": [{"id": settings.gemini_model, "name": settings.gemini_model}], "default": settings.gemini_model}


def _chat_models(data: dict, keys: tuple[str, ...]) -> list[dict]:
    """Parse LiteLLM /v1/models or /model/info, keeping route IDs verbatim and dropping embedding routes."""
    models = {}
    for item in data.get("data", []):
        model_id = next((item[key] for key in keys if item.get(key)), None)
        mode = (item.get("mode") or item.get("model_info", {}).get("mode") or "").lower()
        model_text = f"{model_id} {item.get('litellm_params', {}).get('model', '')}".lower()
        if not model_id or mode in {"embedding", "embeddings"} or "embed" in model_text:
            continue
        models[model_id] = {"id": model_id, "name": model_id}
    return sorted(models.values(), key=lambda model: model["name"].lower())

def _answer_metadata(payload: dict) -> dict:
    return {key: payload.get(key) for key in (
        "source_summary", "query_plan", "trace", "verification", "claim_ledger",
        "evidence_pack", "timeline_events", "evidence", "current_state", "finalization", "mode",
    )}


# Exception text can name internal services; the detail goes to the log only.
QUERY_FAILED = "The query failed. Please try again."


async def _existing_conversation_id(req: QueryRequest) -> Optional[str]:
    """Reject an unknown conversation before the query spends model calls."""
    if req.conversation_id is None:
        return None
    conv_id = str(req.conversation_id)
    if not await conversations.conversation_exists(conv_id):
        raise HTTPException(status_code=404, detail="Conversation not found")
    return conv_id


async def _accept_attempt(req: QueryRequest, conv_id: Optional[str]) -> tuple[Optional[str], Optional[list]]:
    """Save a tracked submission's question and running attempt before any model call.

    Returns the attempt ID and the history read at admission, or (None, None) for an untracked request.
    A retry sets the request's question, mode and model to the saved ones."""
    if req.submission_id is None:
        if req.retry_of is not None:
            raise HTTPException(status_code=422, detail="retry_of requires submission_id")
        return None, None
    if conv_id is None:
        raise HTTPException(status_code=422, detail="submission_id requires conversation_id")
    admission = asyncio.ensure_future(conversations.start_attempt(
        conv_id, req.submission_id, req.question, req.mode, req.model, req.model or query_engine.model, req.retry_of))
    try:
        admitted = await asyncio.shield(admission)
    except conversations.AttemptConflict as exc:
        raise HTTPException(status_code=409, detail=exc.detail)
    except asyncio.CancelledError:
        await _finish_despite_cancel(_fail_if_admitted(admission, str(req.submission_id)))
        raise
    if req.retry_of is not None:
        req.question, req.mode, req.model = admitted["question"], admitted["mode"], admitted["model"]
    return str(req.submission_id), admitted["history"]


async def _fail_if_admitted(admission: asyncio.Future, attempt_id: str) -> None:
    """The admission can still commit. Only the request whose admission inserted the attempt may fail it."""
    try:
        await admission
    except Exception:
        return  # A conflict or a failed admission inserted no attempt for this request.
    await _fail_attempt(attempt_id, interrupted=True)


async def _finish_despite_cancel(cleanup) -> None:
    """Run cleanup to the end in its own task, even if the caller is cancelled again meanwhile."""
    task = asyncio.ensure_future(cleanup)
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            pass


async def _fail_attempt(attempt_id: Optional[str], interrupted: bool = False) -> None:
    """A cancelled worker (shutdown, or a dropped /query request) is interrupted; anything else failed."""
    if attempt_id is None:
        return
    try:
        if interrupted:
            await conversations.fail_attempt(attempt_id, None, "interrupted")
        else:
            await conversations.fail_attempt(attempt_id, QUERY_FAILED)
    except Exception:
        logger.exception("Could not record the failed Ask attempt")


@app.post("/query")
async def query(req: QueryRequest):
    conv_id = await _existing_conversation_id(req)
    attempt_id, conv_history = await _accept_attempt(req, conv_id)
    # The response. A worker owns the question, so an expired question answers at its deadline while its cancelled
    # work finishes draining, and shutdown waits for that work like it does for a streamed question.
    outcome = asyncio.get_running_loop().create_future()
    outcome.add_done_callback(lambda done: done.cancelled() or done.exception())  # an abandoned outcome logs nothing

    async def ask():
        events = None
        expired = False
        try:
            history = conv_history
            if conv_id and attempt_id is None:
                history = await conversations.get_conversation_history(conv_id)

            result = None
            events = query_engine.query_stream(req.question, conversation_history=history, model_override=req.model, mode=req.mode)
            async for event in events:
                if event.get("type") == "expired":
                    expired = True
                    raise TimeoutError("The question's time budget ended")
                if event.get("type") == "complete":
                    result = {key: value for key, value in event.items() if key != "type"}
            paperless_base = settings.effective_paperless_external_url
            for source in result.get("sources", []):
                if source.get("document_id"):
                    source["paperless_url"] = f"{paperless_base}/documents/{source['document_id']}/details"

            # Save to conversation if conversation_id provided
            fields = dict(
                sources=result.get("sources"),
                entities=result.get("entities_found"),
                confidence=result.get("confidence"),
                follow_ups=result.get("follow_up_suggestions"),
                metadata=_answer_metadata(result),
            )
            if attempt_id:
                await conversations.complete_attempt(attempt_id, conv_id, result["answer"], **fields)
            elif conv_id:
                await conversations.add_message(conv_id, "user", req.question)
                await conversations.add_message(conv_id, "assistant", result["answer"], **fields)

            outcome.set_result(result)
        except asyncio.CancelledError:
            # A running row left behind would block every later tracked Ask in this conversation.
            await _finish_despite_cancel(_fail_attempt(attempt_id, interrupted=True))
            raise
        except Exception as exc:
            logger.exception("Query failed")
            failure = HTTPException(status_code=500, detail=QUERY_FAILED)
            if expired or isinstance(exc, QuestionDeadlineExceeded):
                outcome.set_exception(failure)  # the deadline is answered now, even while the save below waits
            await _finish_despite_cancel(_fail_attempt(attempt_id))  # any other failure is saved before the 500
            if not outcome.done():
                outcome.set_exception(failure)
        finally:
            try:
                if events is not None:
                    await _finish_despite_cancel(events.aclose())  # the cancelled work finishes before the client closes
            finally:
                if not outcome.done():
                    outcome.cancel()

    worker = _start_background_worker(ask(), eager=attempt_id is not None)
    worker.add_done_callback(lambda done: outcome.done() or outcome.cancel())  # a worker cancelled before its first step
    try:
        return await asyncio.shield(outcome)
    except asyncio.CancelledError:
        worker.cancel()  # a dropped request ends its question; the worker marks the attempt interrupted
        await _finish_despite_cancel(asyncio.gather(worker, return_exceptions=True))
        raise


@app.post("/query/stream")
async def query_stream(req: QueryRequest):
    """Streaming query endpoint with Server-Sent Events.
    
    Uses background task + queue so the query completes and saves
    even if the client disconnects (e.g. mobile tab backgrounded).
    """

    started = time.monotonic()
    conv_id = await _existing_conversation_id(req)
    attempt_id, conv_history = await _accept_attempt(req, conv_id)
    if conv_id and attempt_id is None:
        conv_history = await conversations.get_conversation_history(conv_id)
        await conversations.add_message(conv_id, "user", req.question)

    queue: asyncio.Queue = asyncio.Queue()

    steps: list = []

    async def write_step(previous, message):
        if previous is not None:
            await asyncio.wait({previous})
        try:
            await conversations.set_attempt_step(attempt_id, message)
        except Exception:
            logger.exception("Could not record the Ask attempt step")

    def drop_pending_steps():
        """Before any terminal write: a stalled progress write must not hold the connection that write needs.
        Each write is cancelled once, so a cancellation that is still cleaning up is not interrupted."""
        while steps:
            steps.pop().cancel()

    async def _run_query():
        """Background task: runs query to completion, saves result regardless of client."""
        events = query_engine.query_stream(req.question, conversation_history=conv_history, model_override=req.model, mode=req.mode)
        try:
            paperless_base = settings.effective_paperless_external_url
            final_sources = None
            final_entities = None
            final_confidence = None
            final_follow_ups = None
            final_metadata = None

            async for event in events:
                if event.get("type") == "expired":
                    raise TimeoutError("The question's time budget ended")  # the failure path below reports it
                if event.get("type") == "status" and attempt_id:
                    # Progress is best-effort and never holds the question: a slow write must not delay the
                    # answer, the deadline or the failure report. Each write waits for the one before it.
                    steps.append(asyncio.Task(write_step(steps[-1] if steps else None, event.get("message", "")),
                                              loop=asyncio.get_running_loop(), eager_start=True))
                if event.get("type") == "complete" and event.get("sources"):
                    for source in event["sources"]:
                        if source.get("document_id"):
                            source["paperless_url"] = f"{paperless_base}/documents/{source['document_id']}/details"
                if event.get("type") == "complete":
                    final_sources = event.get("sources")
                    final_entities = event.get("entities_found")
                    final_confidence = event.get("confidence")
                    final_follow_ups = event.get("follow_up_suggestions")
                    final_metadata = _answer_metadata(event)

                # Save before queueing "complete": a failed save must not follow a delivered answer.
                if event.get("type") == "complete" and conv_id:
                    drop_pending_steps()
                    full_answer = event.get("answer")
                    if not isinstance(full_answer, str) or not event.get("finalization"):
                        raise ValueError("Query completed without a finalized answer")
                    fields = dict(sources=final_sources, entities=final_entities, confidence=final_confidence,
                                  follow_ups=final_follow_ups, metadata=final_metadata,
                                  query_time_ms=round((time.monotonic() - started) * 1000))
                    if attempt_id:
                        await conversations.complete_attempt(attempt_id, conv_id, full_answer, **fields)
                    else:
                        await conversations.add_message(conv_id, "assistant", full_answer, **fields)

                await queue.put(event)
        except asyncio.CancelledError:
            drop_pending_steps()
            await _finish_despite_cancel(_fail_attempt(attempt_id, interrupted=True))
            raise
        except Exception:
            logger.exception("Streaming query failed")
            drop_pending_steps()
            # The reader gets the reason now, even while a cancelled progress write is still giving its connection
            # back. The failure is saved next, and the Ask page follows a running attempt until it is saved.
            await queue.put({"type": "error", "message": QUERY_FAILED})
            await _finish_despite_cancel(_fail_attempt(attempt_id))  # shutdown must not leave the failure unsaved
        finally:
            drop_pending_steps()
            # A cancelled worker finishes the stream's cleanup, and its Paperless read, before shutdown closes the client.
            try:
                await _finish_despite_cancel(events.aclose())
            finally:
                await queue.put(None)  # sentinel

    # Start query as background task — runs to completion even if client disconnects
    _start_background_worker(_run_query(), eager=attempt_id is not None)

    async def event_generator():
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    # Send SSE comment as keepalive to prevent connection timeout
                    yield ": keepalive\n\n"
                    continue
                if event is None:
                    break
                yield f"data: {json.dumps(event)}" + "\n\n"
        except asyncio.CancelledError:
            pass  # Client disconnected — query task still running in background

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache, no-store, no-transform", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )

# --- Graph Browsing ---

@app.get("/graph/relationship-types")
async def graph_relationship_types():
    from app.relationship_families import classify_relationship

    rows = await graph_store.get_relationship_types()
    result = []
    for row in rows:
        family, assigned_by = classify_relationship(row["type"])
        result.append({**row, "family": family, "assigned_by": assigned_by})
    return result


@app.get("/graph/overview")
async def graph_overview():
    return await graph_store.get_overview()


@app.get("/graph/relationships")
async def graph_relationships(owner: Literal["show", "hide"] = "show", families: Optional[str] = None,
                              support: Literal["all", "supported", "inferred"] = "all", min_docs: int = Query(1, ge=1),
                              entity: Optional[str] = None, neighbor: Optional[str] = None,
                              after: str = "", limit: int = Query(500, ge=1, le=1000)):
    """Read-only pages of individual directed relationships, with the exact total for the filters."""
    if neighbor and not entity:
        raise HTTPException(status_code=400, detail="neighbor requires entity")
    try:
        page = await graph_store.get_relationships(
            owner_hidden=owner == "hide", families=None if families is None else set(families.split(",")),
            support=support, min_docs=min_docs, entity=entity or None, neighbor=neighbor or None, after=after, limit=limit)
    except (DriverError, Neo4jError) as exc:
        # No partial rows or counts leave on a datastore failure.
        raise HTTPException(status_code=503, detail="graph_unavailable") from exc
    await readable_documents(page)
    return page


@app.get("/graph/mentions")
async def graph_mentions(owner: Literal["show", "hide"] = "show", after: str = "",
                         limit: int = Query(1000, ge=1, le=1000)):
    """Read-only pages of document mentions, with the exact total for the owner filter."""
    try:
        return await graph_store.get_mentions(owner_hidden=owner == "hide", after=after, limit=limit)
    except (DriverError, Neo4jError) as exc:
        raise HTTPException(status_code=503, detail="graph_unavailable") from exc


@app.get("/graph/document-source/{doc_id}")
async def graph_document_source(doc_id: int):
    """A mentioned document's title and date, only when Paperless serves it; otherwise its state and nothing else."""
    import httpx

    try:
        source = await paperless_client.get_document(doc_id)
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status == 404:
            return {"doc_id": doc_id, "state": "missing"}
        if status in (401, 403):
            return {"doc_id": doc_id, "state": "denied"}
        raise HTTPException(status_code=503, detail="source_unavailable") from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=503, detail="source_unavailable") from exc
    return {"doc_id": doc_id, "state": "available", "title": source.get("title") or "", "created": source.get("created")}


@app.get("/graph/search")
async def graph_search(q: str = "", type: str = None, limit: int = 20, offset: int = 0,
                       sort: str = "relevance", exclude_documents: bool = False):
    try:
        page = await graph_store.search_nodes(q, node_type=type, limit=limit, offset=offset, include_page=True,
                                              sort=sort, exclude_documents=exclude_documents, graph_fields=True)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _, owner, matches = await graph_store.get_owner_matches()
    duplicates = {person["uuid"] for person in matches[1:]}
    for row in page["results"]:
        row["is_owner"] = owner is not None and row["properties"].get("uuid") == owner
        row["owner_match"] = row["properties"].get("uuid") in duplicates
    # A Document can carry other labels and match a typed search, so each row is classified by its own shape.
    documents = [row for row in page["results"] if _is_document(row["labels"], row["properties"])]
    if documents:
        readable = await paperless_client.visible_document_ids(_cited_ids(
            [(row["labels"], row["properties"]) for row in documents], []))
        for row in documents:
            if not _listed(row["properties"].get("paperless_id"), readable):
                row["properties"] = _document_props(row["labels"], row["properties"], readable)
                if "matched_alias" in row:
                    row["matched_alias"] = None
    if not exclude_documents:
        # The type counts span every page, and a matching Document may sit on a page the server does not check,
        # so they are sent only when the search excludes every Document shape. Rows, the total and paging still
        # count each matching document, readable or not.
        page["doc_types"] = {}
    return {"query": q, "type": type, "owner": owner, **page}


@app.get("/documents")
async def documents(q: str = "", doc_type: str = "", limit: int = 25,
                    offset: int = 0, sort: str = "title", direction: str = "asc", entity: str = ""):
    """Browse the complete indexed Document set, with datastore pagination."""
    try:
        page = await graph_store.search_nodes(q, node_type="Document", limit=limit, offset=offset,
                                             doc_type=doc_type, sort=sort, direction=direction,
                                             include_page=True, entity=entity)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    counts = await graph_store.get_document_entity_counts(
        [row["properties"]["paperless_id"] for row in page["results"] if row["properties"].get("paperless_id") is not None])
    for row in page["results"]:
        row["entity_count"] = counts.get(row["properties"].get("paperless_id"), 0)
    response = {"query": q, "scope": "indexed_documents", **page}
    if entity:
        response["entity"] = await graph_store.get_entity_name(entity)
    return response


async def readable_documents(response: dict) -> set[int]:
    """Blanks the graph's copy of title, date and type for each document Paperless does not list for this token.

    The entries stay, so records, counts and paging are unchanged; the reader sees an untitled, undated document.
    """
    readable = await paperless_client.visible_document_ids(response["documents"])
    response["documents"] = {key: value if int(key) in readable else dict.fromkeys(value)
                             for key, value in response["documents"].items()}
    return readable


# What a relationship keeps for a document Paperless does not list: its ids, support flags and scores.
EVIDENCE_STRUCTURE = ("source_doc", "source_doc_ids", "weight", "inferred", "implied", "confidence")


def _listed(doc_id, readable: set[int]) -> bool:
    return type(doc_id) is int and doc_id in readable


def _is_document(labels, props) -> bool:
    return "Document" in (labels or []) or "paperless_id" in (props or {})


def _cited_documents(props: dict) -> Optional[set[int]]:
    """The documents a relationship's evidence names, or None when a record names no document id."""
    try:
        records = [json.loads(raw) if isinstance(raw, str) else dict(raw) for raw in props.get("support_records") or []]
        if any(type(record.get("source_doc")) is not int for record in records):
            return None
        return set(support_records(props))
    except (ValueError, TypeError, AttributeError):
        return None


def _document_props(labels, props, readable: set[int]):
    """A Document node Paperless does not list keeps its ids only."""
    if not props or not _is_document(labels, props) or _listed(props.get("paperless_id"), readable):
        return props
    return {key: props[key] for key in ("paperless_id", "uuid") if key in props}


def _support_record(raw, readable: set[int]):
    """One stored support record, without its quotes, rationale or other text when Paperless does not list its document."""
    try:
        record = json.loads(raw) if isinstance(raw, str) else dict(raw)
        if _listed(record.get("source_doc"), readable):
            return raw
        kept = {key: record[key] for key in ("source_doc", "inferred", "implied", "confidence") if key in record}
    except (ValueError, TypeError, AttributeError):
        return None
    return json.dumps(kept, sort_keys=True, ensure_ascii=False) if isinstance(raw, str) else kept


def _evidence_props(props, readable: set[int], ends: set) -> dict:
    """Relationship properties, keeping their text only when Paperless lists every document they name or join."""
    if not props:
        return props
    cited = _cited_documents(props)
    if cited is not None and all(_listed(doc_id, readable) for doc_id in cited | ends):
        return props
    # Top-level text cannot be traced to one source once several documents support the link, so it all goes.
    kept = {key: props[key] for key in EVIDENCE_STRUCTURE if key in props}
    if props.get("support_records"):
        kept["support_records"] = [record for raw in props["support_records"]
                                   if (record := _support_record(raw, readable)) is not None]
    return kept


def _cited_ids(nodes, links) -> set[int]:
    """Every Paperless id the nodes are or the links name, for one visibility lookup."""
    ids = {props.get("paperless_id") for labels, props in nodes if _is_document(labels, props)}
    for props in links:
        ids |= _cited_documents(props or {}) or set()
    return {doc_id for doc_id in ids if type(doc_id) is int}


async def readable_graph(graph: dict) -> dict:
    """Applies the visibility check to a graph of raw nodes and links: their ids, labels and structure stay."""
    documents = {_graph_node_id(node["props"]): node["props"].get("paperless_id")
                 for node in graph["nodes"] if _is_document(node["labels"], node["props"])}
    readable = await paperless_client.visible_document_ids(_cited_ids(
        [(node["labels"], node["props"]) for node in graph["nodes"]], [link["props"] for link in graph["relationships"]]))
    for node in graph["nodes"]:
        node["props"] = _document_props(node["labels"], node["props"], readable)
    for link in graph["relationships"]:
        ends = {documents[end] for end in (link["start"], link["end"]) if end in documents}
        link["props"] = _evidence_props(link["props"], readable, ends)
    return graph


@app.get("/graph/node/{node_uuid}")
async def graph_node(node_uuid: str, summary: bool = False):
    node = await graph_store.get_node_summary(node_uuid) if summary else await graph_store.get_node(node_uuid)
    if not node:
        raise HTTPException(status_code=404, detail="Node not found")
    if summary:
        readable = await readable_documents(node)
        # A Document's name is its title; one not confirmed readable keeps its id only.
        listed = {f"doc-{doc_id}" for doc_id in readable}
        for item in [node["focus"], *(link["neighbor"] for link in node["links"])]:
            if (item["label"] == "Document" or str(item["id"]).startswith("doc-")) and item["id"] not in listed:
                item["name"] = ""
        return node
    links = [link for link in node["relationships"] if link.get("rel_type") is not None]
    readable = await paperless_client.visible_document_ids(_cited_ids(
        [(node["labels"], node["properties"])] + [(link["neighbor_labels"], link["neighbor_props"]) for link in links],
        [link["rel_props"] for link in links]))
    focus = {node["properties"].get("paperless_id")} if _is_document(node["labels"], node["properties"]) else set()
    for link in links:
        neighbor = {link["neighbor_props"].get("paperless_id")} if _is_document(link["neighbor_labels"], link["neighbor_props"]) else set()
        link["rel_props"] = _evidence_props(link["rel_props"], readable, focus | neighbor)
        link["neighbor_props"] = _document_props(link["neighbor_labels"], link["neighbor_props"], readable)
    node["properties"] = _document_props(node["labels"], node["properties"], readable)
    return node


@app.get("/graph/subgraph")
async def graph_subgraph(ids: str):
    entity_ids = [value.strip() for value in ids.split(",")]
    if not 2 <= len(entity_ids) <= 150 or not all(entity_ids):
        raise HTTPException(status_code=400, detail="Supply between 2 and 150 comma-separated entity ids")
    links = await graph_store.get_links_among(list(dict.fromkeys(entity_ids)))
    await readable_documents(links)
    return links


@app.get("/graph/link")
async def graph_link(source: str, type: str, target: str):
    link = await graph_store.get_link(source, type, target)
    if link is None:
        raise HTTPException(status_code=404, detail="Link not found")
    # Quotes and rationale come from the document's text, so a document Paperless does not list keeps neither.
    readable = await paperless_client.visible_document_ids(record["doc_id"] for record in link["records"])
    for record in link["records"]:
        if record["doc_id"] not in readable:
            record.update(quotes=[], rationale=None)
    return link


PATH_SEARCH_SECONDS = 5


@app.get("/graph/paths")
async def graph_paths(a: str, b: str, max_len: int = Query(4, ge=2, le=4), k: int = Query(5, ge=1, le=5),
                      include_owner: bool = False, allow_inferred: bool = True):
    async def search():
        _, owner, matches = await graph_store.get_owner_matches()
        # Every Person that matches the owner setting is left out, except an endpoint.
        exclude = [] if include_owner else [person["uuid"] for person in matches if person["uuid"] not in (a, b)]
        # The query timeout only backs up the cancellation below, so the server stops too.
        return await graph_store.find_paths(a, b, max_len=max_len, k=k, exclude=exclude, owner=owner,
                                            allow_inferred=allow_inferred, timeout=PATH_SEARCH_SECONDS + 1)
    try:
        return await asyncio.wait_for(search(), PATH_SEARCH_SECONDS)
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=503, detail="path_search_timeout") from exc


@app.get("/graph/neighbors/{node_uuid}")
async def graph_neighbors(node_uuid: str, depth: int = 2):
    return await readable_graph(await graph_store.get_neighbors(node_uuid, depth=min(depth, 4)))


# --- Entity Resolution ---

@app.post("/resolve-entities")
async def resolve_entities():
    async with _graph_mutation("resolve-entities"):
        """Report identity review candidates; existing UUID merges require review."""
        try:
            report = await entity_resolver.resolve_all_entities()
            return report
        except Exception as e:
            logger.error(f"Entity resolution failed: {e}", exc_info=True)
            raise HTTPException(status_code=500, detail=str(e))
        finally:
            # A batch can mutate the graph before a later pair/metadata write fails.
            await invalidate_on_sync_async()
            _clear_freshness_cache()


@app.get("/entity-review/candidates")
async def entity_review_candidates(limit: int = 50):
    decisions = await embeddings_store.get_entity_review_decisions()
    ignored_pairs = {
        tuple(sorted([d["left_uuid"], d["right_uuid"]]))
        for d in decisions
        if hides_pair(d)
    }
    suggestions = _entity_suggestion_map(decisions)
    candidates = await graph_store.get_entity_review_candidates(ignored_pairs, limit=limit)
    for candidate in candidates:
        pair = tuple(sorted([candidate["left"]["uuid"], candidate["right"]["uuid"]]))
        if pair in suggestions:
            candidate["steward"] = suggestions[pair]
    return {"candidates": candidates, "ignored_count": len(ignored_pairs)}


def _entity_suggestion_map(decisions: list[dict]) -> dict[tuple[str, str], dict]:
    suggestions = {}
    for decision in decisions:
        if decision["decision"] not in SUGGESTION_DECISIONS:
            continue
        pair = tuple(sorted([decision["left_uuid"], decision["right_uuid"]]))
        payload = {}
        note = decision.get("note") or ""
        if note:
            try:
                payload = json.loads(note)
            except Exception:
                payload = {"note": note}
        existing = suggestions.get(pair)
        created_at = decision.get("created_at")
        if not existing or str(created_at) > str(existing.get("created_at", "")):
            suggestions[pair] = {
                "decision": decision["decision"],
                "created_at": created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at),
                **payload,
            }
    return suggestions


@app.post("/entity-review/steward/task", response_model=TaskResponse)
async def entity_review_steward_task(limit: int = 75):
    task_id = await _run_entity_steward_task(limit=min(limit, 200), reason="manual")
    return TaskResponse(task_id=task_id, status="started", message="Entity steward started in background")


@app.post("/entity-review/ignore")
async def entity_review_ignore(req: EntityDecisionRequest):
    async with _graph_mutation("ignore-entity-pair"):
        try:
            decision = await entity_resolver.record_decision(req.left_uuid, req.right_uuid, "ignore", req.note, review_method="entity_review_api")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
    return {"status": "ignored", "decision": decision}


@app.post("/entity-review/split")
async def entity_review_split(req: EntityDecisionRequest):
    async with _graph_mutation("split-entity-pair"):
        try:
            decision = await entity_resolver.record_decision(req.left_uuid, req.right_uuid, "split", req.note, review_method="entity_review_api")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
    return {"status": "split_requested", "decision": decision}


@app.get("/entity-review/identity/{node_uuid}")
async def get_identity_review(node_uuid: str):
    try:
        return await entity_resolver.identity_review(node_uuid)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/entity-review/preview")
async def preview_identity_merge(req: IdentitySelection):
    try:
        result = await entity_resolver.preview_merge([req.primary_uuid, *req.duplicate_uuids])
        await readable_documents(result)
        return result
    except EntityMergeProhibited as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/entity-review/alias")
async def edit_identity_alias(req: AliasEdit):
    async with _graph_mutation("edit-alias"):
        try:
            return await entity_resolver.edit_alias(req.node_uuid, req.version, req.action, req.alias,
                                                    req.review_id, review_method="entity_review_api")
        except (EntityMergeProhibited, MergeDrift) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        finally:
            await invalidate_on_sync_async()
            _clear_freshness_cache()


@app.post("/entity-review/merge-group")
async def merge_identity_group(req: ReviewedSelection):
    """One explicit decision, one graph transaction and one undo. No unrelated steward run."""
    async with _graph_mutation("merge-entities"):
        try:
            merged = await entity_resolver.merge_entities(
                req.primary_uuid, req.duplicate_uuids[0], additional_uuids=tuple(req.duplicate_uuids[1:]),
                expected_version=req.version, review_method="entity_review_api")
            return {"status": "merged", "merge_id": merged["merge_id"], "primary_uuid": req.primary_uuid,
                    "merged_count": len(req.duplicate_uuids)}
        except (EntityMergeProhibited, MergeDrift) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        finally:
            await invalidate_on_sync_async()
            _clear_freshness_cache()


@app.post("/entity-review/merge")
async def entity_review_merge(req: EntityMergeRequest):
    async with _graph_mutation("merge-entities"):
        try:
            merged = await entity_resolver.merge_entities(req.primary_uuid, req.duplicate_uuid, review_method="entity_review_api")
        except EntityMergeProhibited as e:
            raise HTTPException(status_code=409, detail=str(e)) from e
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        except Exception as e:
            logger.error("Entity merge failed: %s", e, exc_info=True)
            raise HTTPException(status_code=500, detail=str(e))
        finally:
            await invalidate_on_sync_async()
            _clear_freshness_cache()
    steward_task_id = await _run_entity_steward_task(reason="post-merge", focus_uuid=req.primary_uuid, limit=25)
    return {"status": "merged", "entity": merged, "steward_task_id": steward_task_id}


@app.post("/entity-review/unmerge")
async def entity_review_unmerge(req: EntityUnmergeRequest):
    async with _graph_mutation("unmerge-entities"):
        try:
            result = await entity_resolver.unmerge_entities(req.merge_id, req.note, review_method="entity_review_api")
        except MergeDrift as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        except Exception as e:
            logger.error("Entity unmerge failed: %s", e, exc_info=True)
            raise HTTPException(status_code=500, detail=str(e))
        finally:
            await invalidate_on_sync_async()
            _clear_freshness_cache()
    # A drifted merge is rebuilt from the duplicate's documents once admission is free.
    result["reindex_task_id"], _ = await _run_reindex_documents_task(
        result["reindex_doc_ids"], task_type="unmerge-reindex",
        message=f"Reindexing {len(result['reindex_doc_ids'])} documents after unmerge")
    return result


@app.get("/entity-review/merges")
async def entity_review_merges(since: datetime | None = None, method: str | None = None, status: str | None = None):
    return {"merges": await embeddings_store.list_merge_journal(since=since, method=method, status=status)}




    # --- Log Endpoints ---


@app.get("/logs")
async def get_logs(limit: int = 100, level: str = None, since: str = None):
    """Return buffered log lines with optional filtering."""
    lines = list(_log_buffer)
    if level and level.upper() in LOG_LEVELS:
        min_level = LOG_LEVELS[level.upper()]
        lines = [l for l in lines if LOG_LEVELS.get(l["level"], 0) >= min_level]
    if since:
        lines = [l for l in lines if l["timestamp"] > since]
    return {"lines": lines[-limit:], "total": len(_log_buffer)}


@app.get("/logs/stream")
async def stream_logs():
    """SSE endpoint for real-time log streaming."""
    lines = deque(maxlen=_log_buffer.maxlen)
    ready = asyncio.Event()
    listener = (asyncio.get_running_loop(), lines, ready)
    _log_listeners.append(listener)

    async def event_generator():
        try:
            while True:
                if lines:
                    yield f"data: {json.dumps(lines.popleft())}\n\n"
                    continue
                ready.clear()
                try:
                    await asyncio.wait_for(ready.wait(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            if listener in _log_listeners:
                _log_listeners.remove(listener)

    return StreamingResponse(event_generator(), media_type="text/event-stream")

# trial
