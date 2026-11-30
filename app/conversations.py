"""Persistent conversation storage using pgvector Postgres."""

import asyncio
import logging
import uuid
import json
from datetime import datetime, timezone
from typing import Optional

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


async def init():
    """Initialize connection pool and create tables."""
    global _pool
    import asyncpg
    _pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=1, max_size=5)

    async with _pool.acquire() as conn:
        await conn.execute("""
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
        """)
        await conn.execute("ALTER TABLE conversation_messages ADD COLUMN IF NOT EXISTS metadata JSONB")
    logger.info("Conversation tables initialized")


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
        msgs = await conn.fetch("""
            SELECT role, content FROM conversation_messages
            WHERE conversation_id = $1
            ORDER BY created_at DESC
            LIMIT $2
        """, uuid.UUID(conv_id), limit)
        # Return in chronological order
        return [{"role": m["role"], "content": m["content"]} for m in reversed(msgs)]
