"""Persistent conversation storage using pgvector Postgres."""

import asyncio
import hashlib
import logging
import uuid
import json
from datetime import datetime, timezone
from typing import Optional

import asyncpg
import httpx
from app.config import settings
from app.graph import graph_store, source_dates
from app.timeline import restore_timeline
from app.answer_coverage import (restore_pipeline_metadata, has_question_pipeline_metadata,
                                restore_question_coverage, restored_sources, question_followups)

logger = logging.getLogger(__name__)


async def _generate_title(message: str) -> str:
    """Generate a short, descriptive conversation title using the LLM."""
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(
                f"{settings.litellm_url}/chat/completions",
                headers={
                    "Authorization": f"Bearer {settings.litellm_api_key or 'unused'}",
                    "Content-Type": "application/json",
                },
                json={
                    "model": settings.gemini_model,
                    "messages": [
                        {
                            "role": "system",
                            "content": (
                                "Generate a very short, descriptive title (3-6 words max) for a chat "
                                "conversation based on the user's message. Return ONLY the title, "
                                "no quotes, no punctuation at the end, no explanation."
                            ),
                        },
                        {
                            "role": "user",
                            "content": message,
                        },
                    ],
                    "max_tokens": 256,
                },
            )

            if response.status_code == 200:
                data = response.json()
                title = data["choices"][0]["message"]["content"].strip()
                title = title.strip('"\'').strip('.')
                if len(title) > 60:
                    title = title[:57] + "..."
                logger.info(f"Generated title: {title}")
                return title
            else:
                logger.warning(f"LLM title generation failed: {response.status_code} {response.text[:200]}")
    except Exception as e:
        logger.warning(f"Failed to generate conversation title: {e}")

    return message[:40].strip() + ("..." if len(message) > 40 else "")

# We share the same Postgres as embeddings (knowledge_graph DB)
_pool = None


INIT_SQL = """
    CREATE TABLE IF NOT EXISTS conversations (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        title TEXT NOT NULL DEFAULT 'New conversation',
        created_at TIMESTAMPTZ DEFAULT NOW(),
        updated_at TIMESTAMPTZ DEFAULT NOW()
    );

    CREATE TABLE IF NOT EXISTS conversation_messages (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
        role TEXT NOT NULL,
        content TEXT NOT NULL,
        sources JSONB,
        entities JSONB,
        confidence FLOAT,
        query_time_ms INTEGER,
        cached BOOLEAN DEFAULT FALSE,
        follow_ups JSONB,
        metadata JSONB,
        created_at TIMESTAMPTZ DEFAULT NOW()
    );

    CREATE INDEX IF NOT EXISTS idx_messages_conv
        ON conversation_messages(conversation_id, created_at);

    ALTER TABLE conversation_messages ADD COLUMN IF NOT EXISTS metadata JSONB;

    -- One row per tracked Ask submission; the client's submission ID is the attempt ID.
    CREATE TABLE IF NOT EXISTS ask_attempts (
        id UUID PRIMARY KEY,
        conversation_id UUID NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        user_message_id UUID NOT NULL REFERENCES conversation_messages(id) ON DELETE CASCADE,
        assistant_message_id UUID REFERENCES conversation_messages(id) ON DELETE CASCADE,
        request_digest TEXT NOT NULL,
        mode TEXT NOT NULL,
        model TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'running',
        step TEXT NOT NULL DEFAULT 'Starting',
        error TEXT,
        started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        finished_at TIMESTAMPTZ
    );

    CREATE UNIQUE INDEX IF NOT EXISTS idx_ask_attempts_running
        ON ask_attempts(conversation_id) WHERE state = 'running';

    -- The boot (API process) whose worker runs the attempt. Rows from before this column have none.
    ALTER TABLE ask_attempts ADD COLUMN IF NOT EXISTS owner UUID;
"""

# This boot's ID. Attempt writes are fenced by it, and startup interrupts running attempts of earlier boots.
OWNER = uuid.uuid4()
# Attempts whose worker is running or finalizing in this process.
_live: set[uuid.UUID] = set()
# Terminal outcomes this process could not save; the next status read of the conversation saves them.
_unsettled: dict[uuid.UUID, tuple[str, Optional[str]]] = {}


async def init():
    """Initialize connection pool and create tables."""
    global _pool
    _pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=1, max_size=5)

    async with _pool.acquire() as conn:
        await conn.execute(INIT_SQL)
    interrupted = await reconcile_prior_boots()
    logger.info("Conversation tables initialized; %d Ask attempts of an earlier boot interrupted", interrupted)


async def reconcile_prior_boots() -> int:
    """Interrupt the running attempts of earlier boots: their workers ended with that process. Run before serving reads."""
    async with _pool.acquire() as conn:
        result = await conn.execute("""
            UPDATE ask_attempts SET state = 'interrupted', finished_at = NOW()
            WHERE state = 'running' AND owner IS DISTINCT FROM $1
        """, OWNER)
    return int(result.split()[-1])


async def close():
    global _pool
    if _pool:
        await _pool.close()


async def list_conversations(limit: int = 50, offset: int = 0) -> list[dict]:
    """List conversations with message count, most recent first."""
    async with _pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT c.id, c.title, c.created_at, c.updated_at,
                   COUNT(m.id) as message_count,
                   MAX(m.created_at) as last_message_at
            FROM conversations c
            LEFT JOIN conversation_messages m ON m.conversation_id = c.id
            GROUP BY c.id
            ORDER BY COALESCE(MAX(m.created_at), c.created_at) DESC
            LIMIT $1 OFFSET $2
        """, limit, offset)
        return [
            {
                "id": str(r["id"]),
                "title": r["title"],
                "created_at": r["created_at"].isoformat(),
                "updated_at": r["updated_at"].isoformat(),
                "message_count": r["message_count"],
                "last_message_at": r["last_message_at"].isoformat() if r["last_message_at"] else None,
            }
            for r in rows
        ]


async def create_conversation(title: str = "New conversation") -> dict:
    """Create a new conversation."""
    async with _pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO conversations (title) VALUES ($1)
            RETURNING id, title, created_at, updated_at
        """, title)
        return {
            "id": str(row["id"]),
            "title": row["title"],
            "created_at": row["created_at"].isoformat(),
            "updated_at": row["updated_at"].isoformat(),
            "messages": [],
        }


async def get_conversation(conv_id: str) -> Optional[dict]:
    """Get conversation with all messages."""
    async with _pool.acquire() as conn:
        conv = await conn.fetchrow(
            "SELECT id, title, created_at, updated_at FROM conversations WHERE id = $1",
            uuid.UUID(conv_id),
        )
        if not conv:
            return None

        msgs = await conn.fetch("""
            SELECT id, role, content, sources, entities, confidence,
                   query_time_ms, cached, follow_ups, metadata, created_at
            FROM conversation_messages
            WHERE conversation_id = $1
            ORDER BY created_at ASC
        """, uuid.UUID(conv_id))

        messages = []
        for m in msgs:
            metadata = json.loads(m["metadata"]) if m["metadata"] else {}
            metadata = restore_pipeline_metadata(metadata, m['content'])
            sources = json.loads(m['sources']) if m['sources'] else None
            if has_question_pipeline_metadata(metadata):
                sources = (restored_sources(metadata)
                           if restore_question_coverage({**metadata, 'answer': m['content']}) is not None else [])
                for source in sources:
                    source['paperless_url'] = (f'{settings.effective_paperless_external_url}'
                                              f"/documents/{source['document_id']}/details")
            if metadata.get("mode") == "timeline" or metadata.get("timeline_events"):
                events, receipt = restore_timeline({**metadata, "answer": m["content"]})
                metadata["timeline_events"] = events
                finalization = metadata.get("finalization")
                metadata["finalization"] = {**(finalization if isinstance(finalization, dict) else {}), "timeline": receipt}
            messages.append({
                "id": str(m["id"]),
                "role": m["role"],
                "content": m["content"],
                "sources": sources,
                "entities": json.loads(m["entities"]) if m["entities"] else None,
                "confidence": (0.0 if isinstance(metadata.get('finalization'), dict) and
                               metadata['finalization'].get('disposition') == 'stored_binding_unavailable' else m["confidence"]),
                "query_time_ms": m["query_time_ms"],
                "cached": m["cached"],
                "follow_ups": (question_followups() if has_question_pipeline_metadata(metadata)
                               else json.loads(m["follow_ups"]) if m["follow_ups"] else None),
                "source_summary": metadata.get("source_summary"),
                "query_plan": metadata.get("query_plan"),
                "trace": metadata.get("trace"),
                "verification": metadata.get("verification"),
                "claim_ledger": metadata.get("claim_ledger"),
                "evidence_pack": metadata.get("evidence_pack"),
                "timeline_events": metadata.get("timeline_events"),
                "evidence": metadata.get("evidence"),
                "current_state": metadata.get("current_state"),
                "finalization": metadata.get("finalization"),
                "mode": metadata.get("mode"),
                "created_at": m["created_at"].isoformat(),
            })

        # Saved answers store no dates; read them now from the indexed documents.
        dates = await source_dates(graph_store, [s['document_id'] for m in messages for s in m['sources'] or []
                                                    if type(s.get('document_id')) is int])
        for message in messages:
            message['source_dates'] = {str(s['document_id']): dates[str(s['document_id'])]
                                       for s in message['sources'] or [] if str(s.get('document_id')) in dates}

        return {
            "id": str(conv["id"]),
            "title": conv["title"],
            "created_at": conv["created_at"].isoformat(),
            "updated_at": conv["updated_at"].isoformat(),
            "messages": messages,
        }


async def rename_conversation(conv_id: str, title: str) -> Optional[dict]:
    """Rename a conversation."""
    async with _pool.acquire() as conn:
        row = await conn.fetchrow("""
            UPDATE conversations SET title = $2, updated_at = NOW()
            WHERE id = $1
            RETURNING id, title, updated_at
        """, uuid.UUID(conv_id), title)
        if not row:
            return None
        return {"id": str(row["id"]), "title": row["title"], "updated_at": row["updated_at"].isoformat()}


async def delete_conversation(conv_id: str) -> bool:
    """Delete a conversation and all its messages."""
    async with _pool.acquire() as conn:
        result = await conn.execute(
            "DELETE FROM conversations WHERE id = $1", uuid.UUID(conv_id)
        )
        return result == "DELETE 1"


async def add_message(
    conv_id: str,
    role: str,
    content: str,
    sources: list = None,
    entities: list = None,
    confidence: float = None,
    query_time_ms: int = None,
    cached: bool = False,
    follow_ups: list = None,
    metadata: dict = None,
) -> dict:
    """Add a message to a conversation."""
    async with _pool.acquire() as conn:
        return await _insert_message(conn, conv_id, role, content, sources, entities, confidence,
                                     query_time_ms, cached, follow_ups, metadata)


async def _insert_message(
    conn,
    conv_id: str,
    role: str,
    content: str,
    sources: list = None,
    entities: list = None,
    confidence: float = None,
    query_time_ms: int = None,
    cached: bool = False,
    follow_ups: list = None,
    metadata: dict = None,
) -> dict:
    """Insert a message on the caller's connection, inside its transaction if it has one."""
    row = await conn.fetchrow("""
        INSERT INTO conversation_messages
            (conversation_id, role, content, sources, entities, confidence,
             query_time_ms, cached, follow_ups, metadata)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        RETURNING id, created_at
    """,
        uuid.UUID(conv_id),
        role,
        content,
        json.dumps(sources) if sources else None,
        json.dumps(entities) if entities else None,
        confidence,
        query_time_ms,
        cached,
        json.dumps(follow_ups) if follow_ups else None,
        json.dumps(metadata) if metadata else None,
    )

    # Set placeholder title from first user message (will be replaced by AI title from frontend)
    if role == "user":
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM conversation_messages WHERE conversation_id = $1 AND role = 'user'",
            uuid.UUID(conv_id),
        )
        if count == 1:  # First user message — set placeholder
            title = content[:80].strip()
            if len(content) > 80:
                title += "..."
            await conn.execute(
                "UPDATE conversations SET title = $2, updated_at = NOW() WHERE id = $1",
                uuid.UUID(conv_id), title,
            )

    # Update conversation timestamp
    await conn.execute(
        "UPDATE conversations SET updated_at = NOW() WHERE id = $1",
        uuid.UUID(conv_id),
    )

    return {
        "id": str(row["id"]),
        "role": role,
        "content": content,
        "created_at": row["created_at"].isoformat(),
    }


async def conversation_exists(conv_id: str) -> bool:
    async with _pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM conversations WHERE id = $1)", uuid.UUID(conv_id)
        )


async def get_conversation_history(conv_id: str, limit: int | None = 10) -> list[dict]:
    """Get recent model context; full saved conversations use get_conversation."""
    async with _pool.acquire() as conn:
        return await _recent_history(conn, conv_id, limit)


async def _recent_history(conn, conv_id: str, limit: int | None = 10, before: Optional[uuid.UUID] = None) -> list[dict]:
    """The latest turns, or with `before`, the latest turns saved before that message."""
    msgs = await conn.fetch("""
        SELECT role, content FROM conversation_messages
        WHERE conversation_id = $1
          AND ($3::uuid IS NULL OR created_at < (SELECT created_at FROM conversation_messages WHERE id = $3))
        ORDER BY created_at DESC
        LIMIT $2
    """, uuid.UUID(conv_id), limit, before)
    # Return in chronological order
    return [{"role": m["role"], "content": m["content"]} for m in reversed(msgs)]


class AttemptConflict(Exception):
    """A tracked submission was not accepted; `detail` is the safe 409 body."""

    def __init__(self, detail: dict):
        super().__init__(detail["reason"])
        self.detail = detail


async def start_attempt(conv_id: str, attempt_id: uuid.UUID, question: str, mode: str,
                        submitted_model: Optional[str], resolved_model: str,
                        retry_of: Optional[uuid.UUID] = None) -> dict:
    """Save the question and its running attempt together, or neither.

    A retry reuses the saved question of `retry_of` with its mode and model, and saves no new user turn.
    Returns the question, mode and model to run, and the history that precedes the question."""
    request = [conv_id, question, mode, submitted_model] if retry_of is None else [conv_id, "retry", str(retry_of)]
    digest = hashlib.sha256(json.dumps(request).encode()).hexdigest()
    live = False
    try:
        async with _pool.acquire() as conn:
            try:
                async with conn.transaction():
                    # One admission per conversation at a time, so a conflict names the attempt that caused it.
                    await conn.execute("SELECT 1 FROM conversations WHERE id = $1 FOR UPDATE", uuid.UUID(conv_id))
                    row = await conn.fetchrow(
                        "SELECT conversation_id, request_digest, state FROM ask_attempts WHERE id = $1", attempt_id)
                    if row is not None:
                        if str(row["conversation_id"]) == conv_id and row["request_digest"] == digest:
                            raise AttemptConflict({"reason": "already_submitted", "attempt_id": str(attempt_id),
                                                   "state": row["state"]})
                        raise AttemptConflict({"reason": "submission_id_reused"})
                    active = await conn.fetchval(
                        "SELECT id FROM ask_attempts WHERE conversation_id = $1 AND state = 'running'", uuid.UUID(conv_id))
                    if active is not None:
                        raise AttemptConflict({"reason": "attempt_active", "attempt_id": str(active)})
                    if retry_of is None:
                        history = await _recent_history(conn, conv_id)
                        message_id = uuid.UUID((await _insert_message(conn, conv_id, "user", question))["id"])
                        model = resolved_model
                    else:
                        # Only the conversation's latest attempt, after it failed or was interrupted. A second reader's
                        # retry of the same attempt finds the first one's attempt here and follows it.
                        latest = await conn.fetchrow("""
                            SELECT a.id, a.state, a.user_message_id, a.mode, a.model, m.content
                            FROM ask_attempts a JOIN conversation_messages m ON m.id = a.user_message_id
                            WHERE a.conversation_id = $1 ORDER BY a.started_at DESC, a.id LIMIT 1
                        """, uuid.UUID(conv_id))
                        if latest is None or latest["id"] != retry_of or latest["state"] not in ("failed", "interrupted"):
                            raise AttemptConflict({"reason": "not_retryable",
                                                   "attempt_id": str(latest["id"]) if latest else None,
                                                   "state": latest["state"] if latest else None})
                        message_id, question, mode, model = (latest["user_message_id"], latest["content"],
                                                             latest["mode"], latest["model"])
                        history = await _recent_history(conn, conv_id, before=message_id)
                    await conn.execute("""
                        INSERT INTO ask_attempts (id, conversation_id, user_message_id, request_digest, mode, model, owner)
                        VALUES ($1, $2, $3, $4, $5, $6, $7)
                    """, attempt_id, uuid.UUID(conv_id), message_id, digest, mode, model, OWNER)
                    # Live before the commit makes the row readable, so a status read never takes it for an orphan.
                    _live.add(attempt_id)
                    live = True
                return {"history": history, "question": question, "mode": mode, "model": model}
            except asyncpg.UniqueViolationError:
                # The same ID was admitted at the same moment in another conversation.
                raise AttemptConflict({"reason": "submission_id_reused"})
    except BaseException:
        # Includes a failed connection release after the commit: no worker starts, so a status read may settle it.
        if live:
            _live.discard(attempt_id)
        raise


async def set_attempt_step(attempt_id: str, step: str) -> None:
    async with _pool.acquire() as conn:
        await conn.execute(
            "UPDATE ask_attempts SET step = $2 WHERE id = $1 AND state = 'running' AND owner = $3 AND step <> $2",
            uuid.UUID(attempt_id), step, OWNER)


async def complete_attempt(attempt_id: str, conv_id: str, content: str, **fields) -> dict:
    """Save the answer and mark the attempt succeeded together, or neither."""
    async with _pool.acquire() as conn, conn.transaction():
        message = await _insert_message(conn, conv_id, "assistant", content, **fields)
        done = await conn.fetchval("""
            UPDATE ask_attempts SET state = 'succeeded', assistant_message_id = $3, finished_at = NOW()
            WHERE id = $1 AND conversation_id = $2 AND state = 'running' AND owner = $4 RETURNING id
        """, uuid.UUID(attempt_id), uuid.UUID(conv_id), uuid.UUID(message["id"]), OWNER)
        if done is None:
            # An interrupted or retried attempt's late answer is rolled back with this transaction.
            raise RuntimeError("Ask attempt is no longer running")
    _live.discard(uuid.UUID(attempt_id))
    return message


async def fail_attempt(attempt_id: str, error: Optional[str], state: str = "failed") -> None:
    """End a running attempt as failed or interrupted. If the database is unavailable, a later status read saves it."""
    attempt = uuid.UUID(attempt_id)
    try:
        async with _pool.acquire() as conn:
            await conn.execute("""
                UPDATE ask_attempts SET state = $3, error = $2, finished_at = NOW()
                WHERE id = $1 AND state = 'running' AND owner = $4
            """, attempt, error, state, OWNER)
    except BaseException:
        _unsettled[attempt] = (state, error)
        raise
    finally:
        _live.discard(attempt)


async def _settle_orphans(conn, conv_id: uuid.UUID) -> None:
    """End this boot's running attempts that have no live worker, with the outcome the worker could not save.

    A row that a late commit already ended (an answer saved before the connection dropped) is left as it is."""
    rows = await conn.fetch("SELECT id FROM ask_attempts WHERE conversation_id = $1 AND state = 'running' AND owner = $2",
                            conv_id, OWNER)
    for row in rows:
        if row["id"] in _live:
            continue
        state, error = _unsettled.get(row["id"], ("interrupted", None))
        await conn.execute("""
            UPDATE ask_attempts SET state = $2, error = $3, finished_at = NOW() WHERE id = $1 AND state = 'running'
        """, row["id"], state, error)
        _unsettled.pop(row["id"], None)


async def get_attempt_status(conv_id: str, attempt_id: Optional[uuid.UUID] = None) -> Optional[dict]:
    """Read one attempt of this conversation (the latest by default). Never starts model calls."""
    async with _pool.acquire() as conn:
        await _settle_orphans(conn, uuid.UUID(conv_id))
        row = await conn.fetchrow("""
            SELECT a.id, a.state, a.step, a.mode, a.model, a.error, a.started_at,
                   a.user_message_id, a.assistant_message_id, m.content AS question,
                   EXTRACT(EPOCH FROM COALESCE(a.finished_at, clock_timestamp()) - a.started_at) AS elapsed
            FROM ask_attempts a JOIN conversation_messages m ON m.id = a.user_message_id
            WHERE a.conversation_id = $1 AND ($2::uuid IS NULL OR a.id = $2)
            ORDER BY a.started_at DESC, a.id
            LIMIT 1
        """, uuid.UUID(conv_id), attempt_id)
    if row is None:
        return None
    return {
        "attempt_id": str(row["id"]),
        "conversation_id": conv_id,
        "state": row["state"],
        "step": row["step"],
        "mode": row["mode"],
        "model": row["model"],
        "started_at": row["started_at"].isoformat(),
        "elapsed_ms": int(row["elapsed"] * 1000),
        "question": {"message_id": str(row["user_message_id"]), "content": row["question"]},
        "assistant_message_id": str(row["assistant_message_id"]) if row["assistant_message_id"] else None,
        "error": row["error"],
    }
