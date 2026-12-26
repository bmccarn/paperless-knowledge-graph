import logging
import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar

from app.async_ownership import owned_call
import json
import re
from typing import Optional

import asyncpg
from openai import AsyncOpenAI

from app.config import settings
from app.retry import QUICK_BACKOFF, model_client_options, retry_db, retry_with_backoff

logger = logging.getLogger(__name__)

_QUERY_EMBEDDINGS = ContextVar("query_embeddings", default=None)


def _literal_substring(query: str) -> str:
    """Keep the exact ILIKE branch literal. Trigram search still takes the original query."""
    return query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@asynccontextmanager
async def query_embedding_scope():
    """Share search vectors only within one request; drain tasks before I/O closes."""
    tasks = {}
    token = _QUERY_EMBEDDINGS.set(tasks)
    try:
        yield
    finally:
        _QUERY_EMBEDDINGS.reset(token)
        for task in tasks.values():
            if not task.done():
                task.cancel()
        async def drain():
            await asyncio.gather(*tasks.values(), return_exceptions=True)
        await owned_call(drain())


EMBEDDING_DIMENSIONS = 3072  # text-embedding-3-large
# OpenAI allows 2048 inputs, 8192 tokens per input and 300,000 tokens per embeddings request
# (https://github.com/openai/openai-openapi). 32 inputs at the per-input cap stay under that total.
EMBEDDING_BATCH_SIZE = 32
# Lowest trigram similarity that keyword_search returns.
KEYWORD_SIMILARITY_THRESHOLD = 0.1

INIT_SQL = f"""
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS document_embeddings (
    id SERIAL PRIMARY KEY,
    document_id INTEGER NOT NULL,
    chunk_index INTEGER NOT NULL DEFAULT 0,
    content TEXT NOT NULL,
    title TEXT,
    doc_type TEXT,
    embedding vector({EMBEDDING_DIMENSIONS}),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(document_id, chunk_index)
);

CREATE TABLE IF NOT EXISTS entity_embeddings (
    id SERIAL PRIMARY KEY,
    entity_uuid TEXT NOT NULL UNIQUE,
    entity_name TEXT NOT NULL,
    entity_type TEXT,
    content TEXT NOT NULL,
    embedding vector({EMBEDDING_DIMENSIONS}),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

ALTER TABLE document_embeddings ADD COLUMN IF NOT EXISTS source_kind TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE document_embeddings ADD COLUMN IF NOT EXISTS source_content TEXT;

CREATE TABLE IF NOT EXISTS sync_state (
    id INTEGER PRIMARY KEY DEFAULT 1,
    last_sync_at TIMESTAMPTZ,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS document_hashes (
    document_id INTEGER PRIMARY KEY,
    content_hash VARCHAR(64) NOT NULL,
    processed_at TIMESTAMP DEFAULT NOW()
);

ALTER TABLE document_hashes ADD COLUMN IF NOT EXISTS ingestion_fingerprint VARCHAR(64);

CREATE TABLE IF NOT EXISTS document_extraction_failures (
    document_id INTEGER PRIMARY KEY,
    fingerprint VARCHAR(64) NOT NULL,
    attempts INTEGER NOT NULL,
    last_failed_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS document_feedback (
    id SERIAL PRIMARY KEY,
    document_id INTEGER NOT NULL,
    reason TEXT NOT NULL,
    note TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

ALTER TABLE document_feedback ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'open';
ALTER TABLE document_feedback ADD COLUMN IF NOT EXISTS resolution TEXT;
ALTER TABLE document_feedback ADD COLUMN IF NOT EXISTS resolution_note TEXT;
ALTER TABLE document_feedback ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ;
ALTER TABLE document_feedback ADD COLUMN IF NOT EXISTS resolved_content_hash TEXT;
CREATE INDEX IF NOT EXISTS idx_document_feedback_open
ON document_feedback(document_id) WHERE status = 'open';

CREATE TABLE IF NOT EXISTS entity_review_decisions (
    id SERIAL PRIMARY KEY,
    left_uuid TEXT NOT NULL,
    right_uuid TEXT NOT NULL,
    decision TEXT NOT NULL,
    note TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(left_uuid, right_uuid, decision)
);

ALTER TABLE entity_review_decisions ADD COLUMN IF NOT EXISTS left_identity JSONB;
ALTER TABLE entity_review_decisions ADD COLUMN IF NOT EXISTS right_identity JSONB;
ALTER TABLE entity_review_decisions ADD COLUMN IF NOT EXISTS provenance TEXT NOT NULL DEFAULT 'legacy_unknown';
ALTER TABLE entity_review_decisions ADD COLUMN IF NOT EXISTS identity_status TEXT NOT NULL DEFAULT 'unassessed';
ALTER TABLE entity_review_decisions ADD COLUMN IF NOT EXISTS review_id TEXT;
ALTER TABLE entity_review_decisions ADD COLUMN IF NOT EXISTS review_method TEXT NOT NULL DEFAULT 'legacy_unknown';

CREATE TABLE IF NOT EXISTS entity_merge_journal (
    merge_id       TEXT PRIMARY KEY,
    review_id      TEXT,
    primary_uuid   TEXT NOT NULL,
    duplicate_uuid TEXT NOT NULL,
    decision       TEXT NOT NULL,
    review_method  TEXT NOT NULL,
    before_image   JSONB NOT NULL,
    after_image    JSONB,
    risk_flags     JSONB NOT NULL DEFAULT '[]',
    status         TEXT NOT NULL DEFAULT 'pending',
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    reverted_at    TIMESTAMPTZ,
    reverted_by    TEXT,
    revert_note    TEXT
);
CREATE INDEX IF NOT EXISTS idx_merge_journal_primary ON entity_merge_journal(primary_uuid, created_at);

INSERT INTO sync_state (id, last_sync_at) VALUES (1, NULL)
ON CONFLICT (id) DO NOTHING;

CREATE INDEX IF NOT EXISTS idx_doc_embeddings_doc_id ON document_embeddings(document_id);

CREATE INDEX IF NOT EXISTS idx_content_trgm
ON document_embeddings USING GIN (content gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_content_trgm_count
ON document_embeddings (cardinality(show_trgm(content)));

CREATE INDEX IF NOT EXISTS idx_entity_content_trgm
ON entity_embeddings USING GIN (content gin_trgm_ops);

DROP INDEX IF EXISTS idx_embeddings_halfvec_hnsw;
DROP INDEX IF EXISTS idx_entity_halfvec_hnsw;
"""


def _find_table_regions(content: str) -> list:
    """Find all markdown table regions in content.
    Returns list of (start_pos, end_pos, header_text) tuples.
    A table region spans from the header row through all contiguous data rows.
    The header_text includes the header row + separator row for prepending."""
    lines = content.split('\n')
    regions = []
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        # Look for separator rows (| :--- | or | --- |) to identify tables
        if re.match(r'^\|[\s:]*-{2,}', line):
            if i > 0 and lines[i - 1].strip().startswith('|'):
                header = lines[i - 1].rstrip() + '\n' + lines[i].rstrip() + '\n'
                # Table starts at the header row
                table_start = sum(len(lines[j]) + 1 for j in range(i - 1))
                # Scan forward to find end of table
                j = i + 1
                while j < len(lines):
                    jline = lines[j].strip()
                    if jline.startswith('|'):
                        j += 1
                        continue
                    if not jline:
                        # Empty line — check if table continues after it
                        if j + 1 < len(lines) and lines[j + 1].strip().startswith('|'):
                            j += 1
                            continue
                        break
                    break  # Non-table, non-empty line
                table_end = sum(len(lines[k]) + 1 for k in range(j))
                regions.append((table_start, table_end, header))
                i = j
                continue
        i += 1
    return regions


def chunk_text(content: str, chunk_size: int = 4000, overlap: int = 800, *, include_table_headers: bool = True) -> list[str]:
    """Split text into chunks using paragraph/sentence boundaries with overlap.
    Table-aware: when a chunk starts inside a markdown table, the table's header
    row and separator row are prepended so the chunk is self-contained and the
    LLM can interpret column values correctly. Source certification disables
    inserted headers to retain the original contiguous intervals and indices."""
    if not content or not content.strip():
        return []
    if len(content) <= chunk_size:
        return [content]

    # Pre-compute table regions for header prepending
    table_regions = _find_table_regions(content)

    # Phase 1: Normal boundary-aware chunking
    raw_chunks = []
    chunk_starts = []
    start = 0
    while start < len(content):
        end = start + chunk_size
        if end >= len(content):
            chunk = content[start:]
            if chunk.strip():
                raw_chunks.append(chunk)
                chunk_starts.append(start)
            break

        # Try to find a good break point
        segment = content[start:end]
        # Try paragraph boundary
        break_pos = segment.rfind('\n\n')
        if break_pos > chunk_size // 2:
            end = start + break_pos + 2
        else:
            # Try line boundary
            break_pos = segment.rfind('\n')
            if break_pos > chunk_size // 2:
                end = start + break_pos + 1
            else:
                # Try sentence boundary
                break_pos = segment.rfind('. ')
                if break_pos > chunk_size // 2:
                    end = start + break_pos + 2

        chunk = content[start:end]
        if chunk.strip():
            raw_chunks.append(chunk)
            chunk_starts.append(start)

        # Move start with overlap
        start = end - overlap
        if start <= (end - chunk_size):
            start = end  # Prevent infinite loop

    if not raw_chunks:
        return [content[:chunk_size]]
    if not include_table_headers:
        return raw_chunks

    # Phase 2: Prepend table headers to continuation chunks that start within a table
    result = [raw_chunks[0]]
    for i in range(1, len(raw_chunks)):
        chunk = raw_chunks[i]
        pos = chunk_starts[i]

        for tstart, tend, header in table_regions:
            if tstart < pos < tend:
                # This chunk starts inside this table — prepend header if not already present
                header_first_line = header.split('\n')[0].strip()
                if header_first_line not in chunk:
                    chunk = header + chunk
                break

        result.append(chunk)

    return result


def table_header_chunks(content: str, raw_chunks: list[str]) -> dict[int, int | None]:
    """Locate a separate original header chunk for each table continuation.

    Both locations must be unique original intervals. None records a required
    header that cannot fit or be bound; callers must not invent its context.
    """
    from markdown_it import MarkdownIt

    starts = []
    for chunk in raw_chunks:
        start = content.find(chunk)
        starts.append(start if start >= 0 and content.find(chunk, start+1) < 0 else None)
    result = {}
    # Certification uses actual table boundaries, including adjacent tables
    # separated only by a blank line. The legacy retrieval chunker stays stable.
    line_offsets = [0] + [match.end() for match in re.finditer(r'\r\n|\r|\n', content)]
    def offset(line):
        return line_offsets[line] if line < len(line_offsets) else len(content)
    for token in MarkdownIt('commonmark').enable('table').parse(content):
        if token.type != 'table_open' or token.map is None:
            continue
        table_start, table_end = (offset(line) for line in token.map)
        header_end = offset(token.map[0]+2)
        candidates = [i for i, start in enumerate(starts) if start is not None
                      and start <= table_start and start+len(raw_chunks[i]) >= header_end]
        header = max(candidates, key=lambda i: starts[i]) if candidates else None
        for index, start in enumerate(starts):
            if start is not None and table_start < start < table_end:
                result[index] = header
    return result


# The largest magnitude pgvector's float32 parser accepts; the next double up is refused as out of range.
VECTOR_VALUE_LIMIT = 3.4028235677973366e38


def is_vector_value_list(vector) -> bool:
    """Whether every component is a number that pgvector stores: finite and within float32 range."""
    try:
        return all(not isinstance(v, bool) and abs(v) <= VECTOR_VALUE_LIMIT for v in vector)  # NaN and inf fail the bound
    except TypeError:
        return False


def entity_embedding_text(name: str, entity_type: str = "", description: str = "",
                          connected_names: list[str] = None) -> str:
    """The text embedded for an entity: name + type + description + connections."""
    parts = [name]
    if entity_type:
        parts.append(f"type: {entity_type}")
    if description:
        parts.append(description)
    if connected_names:
        parts.append("connected to: " + ", ".join(connected_names[:10]))
    return " | ".join(parts)


class SearchUnavailable(RuntimeError):
    """A failed sampled search retains any rows already returned by the store."""
    def __init__(self, partial_results=()):
        super().__init__('search_unavailable')
        self.partial_results = [dict(row) for row in partial_results]


class EmbeddingsStore:
    def __init__(self):
        self.pool: Optional[asyncpg.Pool] = None
        self.openai = AsyncOpenAI(
            base_url=settings.litellm_url,
            api_key=settings.litellm_api_key,
            **model_client_options(),
        )
        self.model = settings.embedding_model

    async def init(self):
        self.pool = await asyncpg.create_pool(
            host=settings.postgres_host,
            port=settings.postgres_port,
            database=settings.postgres_db,
            user=settings.postgres_user,
            password=settings.postgres_password,
            min_size=2,
            max_size=10,
        )
        await self._migrate_dimensions()

        async with self.pool.acquire() as conn:
            await conn.execute(INIT_SQL)
        logger.info("Embeddings store initialized (exact search default, entity table, pg_trgm)")

    async def _migrate_dimensions(self):
        """Refuse incompatible schemas; startup must never erase existing data."""
        async with self.pool.acquire() as conn:
            for table in ("document_embeddings", "entity_embeddings"):
                col_type = await conn.fetchval("""
                    SELECT format_type(atttypid, atttypmod) FROM pg_attribute
                    WHERE attrelid = to_regclass($1) AND attname = 'embedding'
                    """, table)
                if col_type and col_type != f"vector({EMBEDDING_DIMENSIONS})":
                    raise RuntimeError(f"{table}.embedding is {col_type}, expected vector({EMBEDDING_DIMENSIONS}); "
                                       "prepare an explicit backed-up migration before starting this version")

    async def close(self):
        if self.pool:
            await self.pool.close()
            self.pool = None
        await self.openai.close()

    async def generate_embedding(self, text: str, *, strict: bool = False) -> list[float]:
        """Generate embedding via LiteLLM proxy."""
        try:
            async def _call():
                resp = await self.openai.embeddings.create(
                    model=self.model,
                    input=text if strict else text[:24000],
                )
                return resp.data[0].embedding
            # A strict (question-pipeline) search waits briefly between attempts and keeps provider text out of the log.
            pacing = {**QUICK_BACKOFF, "redact": True} if strict else {}
            return await retry_with_backoff(_call, operation='generate_embedding', **pacing)
        except Exception as e:
            if strict:
                raise SearchUnavailable() from None
            logger.error(f"Embedding generation failed: {e}")
            return []

    async def generate_embeddings(self, texts: list[str]) -> list[list[float]]:
        """Embed many texts in few requests; result[i] belongs to texts[i].

        Raises on any failed request or malformed reply, so a caller never stores a
        missing, misplaced, wrong-sized or unstorable vector, and a batch never half writes.
        """
        vectors: list[list[float]] = []
        for start in range(0, len(texts), EMBEDDING_BATCH_SIZE):
            batch = [text[:24000] for text in texts[start:start + EMBEDDING_BATCH_SIZE]]
            async def _call():
                resp = await self.openai.embeddings.create(model=self.model, input=batch)
                if any(type(row.index) is not int for row in resp.data):  # the SDK does not coerce a JSON true
                    raise ValueError("Embedding reply has a non-integer index")
                rows = sorted(resp.data, key=lambda row: row.index)
                if [row.index for row in rows] != list(range(len(batch))):
                    raise ValueError("Embedding reply does not cover each input exactly once")
                if any(len(row.embedding) != EMBEDDING_DIMENSIONS for row in rows):
                    raise ValueError(f"Embedding reply has a vector that is not {EMBEDDING_DIMENSIONS} values long")
                if not all(is_vector_value_list(row.embedding) for row in rows):
                    raise ValueError("Embedding reply has a component that is not a finite float32 number")
                return [row.embedding for row in rows]
            try:
                vectors.extend(await retry_with_backoff(_call, operation='generate_embeddings'))
            except Exception as e:
                logger.error(f"Embedding generation failed: {e}")
                raise RuntimeError("Embedding generation failed") from e  # no provider text in task results
        return vectors

    async def generate_rich_embedding(self, name: str, entity_type: str = "",
                                       description: str = "", connected_names: list[str] = None) -> list[float]:
        """Generate a richer embedding for entities: name + type + description + connections."""
        return await self.generate_embedding(entity_embedding_text(name, entity_type, description, connected_names))

    async def store_entity_embedding(self, entity_uuid: str, entity_name: str,
                                      entity_type: str = "", content: str = "",
                                      connected_names: list[str] = None, *, only_missing: bool = False,
                                      embedding: list[float] | None = None):
        """Store entity embedding in the entity_embeddings table.

        A caller that batched the request passes the vector for entity_embedding_text(...)."""
        if only_missing:
            async with self.pool.acquire() as conn:
                if await conn.fetchval("SELECT EXISTS(SELECT 1 FROM entity_embeddings WHERE entity_uuid=$1)", entity_uuid):
                    return False
        if not content:
            content = entity_name
        if embedding is None:
            embedding = await self.generate_rich_embedding(
                entity_name, entity_type=entity_type,
                description=content, connected_names=connected_names
            )
        if not embedding:
            raise RuntimeError("Entity embedding generation returned no vector")
        conflict = "DO NOTHING" if only_missing else """DO UPDATE
            SET entity_name = $2, entity_type = $3, content = $4,
                embedding = $5::vector, created_at = NOW()"""
        async def _op():
            async with self.pool.acquire() as conn:
                return await conn.fetchval(
                    f"""
                    INSERT INTO entity_embeddings (entity_uuid, entity_name, entity_type, content, embedding)
                    VALUES ($1, $2, $3, $4, $5::vector)
                    ON CONFLICT (entity_uuid) {conflict}
                    RETURNING entity_uuid
                    """,
                    entity_uuid, entity_name, entity_type, content[:50000], str(embedding),
                )
        return bool(await retry_db(_op, operation='store_entity_embedding'))

    async def store_document_embedding(self, doc_id: int, content: str, chunk_index: int = 0,
                                        title: str = None, doc_type: str = None,
                                        embedding: list[float] | None = None, *,
                                        source_kind: str = "ocr", source_content: str | None = None):
        """Store document content and its embedding."""
        if source_kind not in {"ocr", "generated", "metadata"}:
            raise ValueError("Unknown document source origin")
        if source_kind == "ocr" and source_content is None:
            source_content = content
        if embedding is None:
            embedding = await self.generate_embedding(content)
        if not embedding:
            raise ValueError("Document embedding generation returned no vector")
        async def _op():
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO document_embeddings (document_id, chunk_index, content, title, doc_type, embedding, source_kind, source_content)
                    VALUES ($1, $2, $3, $4, $5, $6::vector, $7, $8)
                    ON CONFLICT (document_id, chunk_index) DO UPDATE
                    SET content = $3, title = $4, doc_type = $5, embedding = $6::vector,
                        source_kind = $7, source_content = $8, created_at = NOW()
                    """,
                    doc_id, chunk_index, content[:50000], title, doc_type, str(embedding), source_kind, source_content,
                )
        await retry_db(_op, operation='store_document_embedding')

    async def acquisition_document_page(self, terms: list[str], *, after: int, limit: int) -> dict:
        """Page distinct lexical leads, including blocked/incomplete derived records.

        Eligibility is checked against originals during acquisition. Searching full
        stored OCR retains late matches; summaries remain retrieval hints only.
        Counts cover the whole matching set, even on an empty terminal page.
        """
        if (not isinstance(terms, list) or any(not isinstance(t, str) or not t for t in terms)
                or type(after) is not int or after < 0 or type(limit) is not int or limit < 1):
            raise ValueError('invalid_acquisition_page_request')
        if not terms:
            return {'document_ids': [], 'candidate_count': 0, 'next_after': None}
        pattern = r"\m(?:" + "|".join(re.escape(t) for t in terms) + r")\M"
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("""
                WITH matching AS MATERIALIZED (
                    SELECT DISTINCT document_id FROM document_embeddings
                    WHERE document_id > 0 AND
                        (coalesce(title, '') || ' ' || coalesce(doc_type, '') || ' ' ||
                         coalesce(source_content, content, '')) ~* $1
                ), page AS (
                    SELECT document_id FROM matching WHERE document_id > $2
                    ORDER BY document_id LIMIT $3
                )
                SELECT ARRAY(SELECT document_id FROM page ORDER BY document_id) AS ids,
                    (SELECT count(*) FROM matching) AS total,
                    EXISTS(SELECT 1 FROM matching WHERE document_id >
                        coalesce((SELECT max(document_id) FROM page), $2)) AS has_more
                """, pattern, after, limit)
        ids = list(row['ids'])
        return {'document_ids': ids, 'candidate_count': int(row['total']),
                'next_after': ids[-1] if ids and row['has_more'] else None}

    async def historical_document_candidates(self, terms: list[str], limit: int = 500) -> dict:
        """Bounded per-document index discovery independent of vector top-k.

        Only certifying, completed, feedback-free records participate. Preview
        text is a retrieval signal; the later chunk fetch supplies exact OCR.
        No embeddings or models are invoked by this metadata query.
        """
        if not terms:
            return {"documents": [], "candidate_count": 0, "truncated": False}
        pattern = r"\m(?:" + "|".join(re.escape(t) for t in terms[:24]) + r")\M"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                WITH matching AS (
                    SELECT e.document_id, e.chunk_index, e.title, e.doc_type,
                           left(coalesce(e.source_content, e.content), 4000) AS preview,
                           row_number() OVER (PARTITION BY e.document_id ORDER BY e.chunk_index) AS rn
                    FROM document_embeddings e
                    JOIN document_hashes h ON h.document_id = e.document_id
                    WHERE e.source_kind IN ('ocr', 'legacy') AND e.chunk_index <> 9999
                      AND coalesce(e.doc_type, '') <> 'no_content'
                      AND NOT EXISTS (SELECT 1 FROM document_feedback f
                                      WHERE f.document_id = e.document_id AND f.status = 'open')
                      AND (coalesce(e.title, '') || ' ' || coalesce(e.doc_type, '') || ' ' ||
                           left(coalesce(e.source_content, e.content), 4000)) ~* $1
                )
                SELECT document_id, title, doc_type, preview, count(*) OVER () AS candidate_count
                FROM matching WHERE rn = 1 ORDER BY document_id LIMIT $2
                """, pattern, limit)
        count = int(rows[0]["candidate_count"]) if rows else 0
        return {"documents": [dict(row) for row in rows], "candidate_count": count, "truncated": count > limit}

    async def get_chunks_for_documents(self, doc_ids: list[int], chunks_per_doc: int = 2, *, relevance_terms: list[str] | None = None, include_opening: bool = False) -> list[dict]:
        """Retrieve stored chunks for multiple documents in a single query.
        Returns up to `chunks_per_doc` chunks per document. Optional query terms
        prioritize matching OCR chunks before chunk order, without model calls.
        include_opening retains chunk zero before relevant later chunks.
        """
        if not doc_ids:
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT document_id, chunk_index, content, title, doc_type, source_kind, source_content
                FROM (
                    SELECT document_id, chunk_index, content, title, doc_type, source_kind, source_content,
                           ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY
                               CASE WHEN $4::boolean AND chunk_index = 0 THEN 0 ELSE 1 END,
                               CASE WHEN $3::text IS NOT NULL AND coalesce(source_content, content) ~* $3 THEN 0 ELSE 1 END,
                               chunk_index) AS rn
                    FROM document_embeddings
                    WHERE document_id = ANY($1::int[])
                ) sub
                WHERE rn <= $2
                ORDER BY document_id, chunk_index
                """,
                doc_ids, chunks_per_doc,
                r"\m(?:" + "|".join(re.escape(t) for t in relevance_terms[:24]) + r")\M" if relevance_terms else None, include_opening,
            )
            return [
                {
                    'document_id': r['document_id'],
                    'chunk_index': r['chunk_index'],
                    'content': r['content'],
                    'title': r['title'],
                    'doc_type': r['doc_type'],
                    'source_kind': r['source_kind'],
                    'source_content': r['source_content'],
                    'similarity': 0.4,  # lower base score for graph-driven results
                }
                for r in rows
            ]

    async def delete_document_embeddings(self, doc_id: int):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM document_embeddings WHERE document_id = $1", doc_id)

    async def get_entity_embedding_name(self, entity_uuid: str) -> str | None:
        async with self.pool.acquire() as conn:
            return await conn.fetchval("SELECT entity_name FROM entity_embeddings WHERE entity_uuid = $1", entity_uuid)

    async def get_entity_embedding_names(self, entity_uuids: list[str]) -> dict[str, str]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT entity_uuid, entity_name FROM entity_embeddings WHERE entity_uuid = ANY($1::text[])",
                                    entity_uuids)
            return {row["entity_uuid"]: row["entity_name"] for row in rows}

    async def delete_entity_embeddings(self, entity_uuids: list[str]):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM entity_embeddings WHERE entity_uuid = ANY($1::text[])", entity_uuids)

    async def _query_embedding(self, query: str, *, strict=False):
        tasks = _QUERY_EMBEDDINGS.get()
        if tasks is None:
            return await self.generate_embedding(query, strict=True) if strict else await self.generate_embedding(query)
        # Strict searches retain their full input and fail-closed transport policy.
        key = (self, query, strict)
        if key not in tasks:
            tasks[key] = asyncio.create_task(self.generate_embedding(query, strict=True) if strict
                                             else self.generate_embedding(query))
        return await asyncio.shield(tasks[key])

    async def vector_search(self, query: str, limit: int = 10, *, strict: bool = False) -> list[dict]:
        """Exact cosine search over every document chunk."""
        embedding = await self._query_embedding(query, strict=strict)
        if not embedding:
            if strict: raise SearchUnavailable()
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT document_id, chunk_index, content, title, doc_type, source_kind, source_content,
                       1 - (embedding <=> $1::vector) AS similarity
                FROM document_embeddings
                ORDER BY (embedding <=> $1::vector) + 0, document_id, chunk_index LIMIT $2
                """, str(embedding), limit)
            return [dict(r) for r in rows]

    async def vector_search_by_doc_ids(self, query: str, doc_ids: list[int], limit: int = 40) -> list[dict]:
        """Vector similarity search scoped to a specific set of document IDs.
        Used by graph-driven retrieval: the graph identifies candidate docs,
        then this method finds which of those docs are most semantically relevant
        to the query. Returns chunks sorted by similarity score."""
        if not doc_ids:
            return []
        embedding = await self._query_embedding(query)
        if not embedding:
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT document_id, chunk_index, content, title, doc_type, source_kind, source_content,
                       1 - (embedding <=> $1::vector) as similarity
                FROM document_embeddings
                WHERE document_id = ANY($3::int[])
                ORDER BY (embedding <=> $1::vector) + 0
                LIMIT $2
                """,
                str(embedding), limit, doc_ids,
            )
            return [dict(r) for r in rows]

    async def entity_vector_search(self, query: str, limit: int = 10, *, strict: bool = False) -> list[dict]:
        """Search entity embeddings by vector similarity."""
        embedding = await self._query_embedding(query, strict=strict)
        if not embedding:
            if strict: raise SearchUnavailable()
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT entity_uuid, entity_name, entity_type, content,
                       1 - (embedding <=> $1::vector) as similarity
                FROM entity_embeddings
                ORDER BY (embedding <=> $1::vector) + 0
                LIMIT $2
                """,
                str(embedding), limit,
            )
            return [dict(r) for r in rows]

    async def entity_keyword_search(self, query: str, limit: int = 10, *, strict: bool = False) -> list[dict]:
        """Search entity embeddings by keyword (trigram similarity + exact match)."""
        trgm_rows = []
        try:
            async with self.pool.acquire() as conn:
                await conn.execute("SET pg_trgm.similarity_threshold = 0.1")
                # Trigram similarity
                trgm_rows = await conn.fetch(
                    """
                    SELECT entity_uuid, entity_name, entity_type, content,
                           similarity(content, $1) AS rank_score
                    FROM entity_embeddings
                    WHERE content % $1
                    ORDER BY rank_score DESC
                    LIMIT $2
                    """,
                    query, limit,
                )
                # Exact substring match
                exact_rows = await conn.fetch(
                    """
                    SELECT entity_uuid, entity_name, entity_type, content,
                           1.0::float AS rank_score
                    FROM entity_embeddings
                    WHERE content ILIKE '%' || $1 || '%'
                    LIMIT $2
                    """,
                    _literal_substring(query), limit,
                )
                # Deduplicate
                seen = set()
                results = []
                for r in list(exact_rows) + list(trgm_rows):
                    if r["entity_uuid"] not in seen:
                        seen.add(r["entity_uuid"])
                        results.append(dict(r))
                return results if strict else results[:limit]
        except Exception as e:
            if strict:
                raise SearchUnavailable(trgm_rows) from None
            logger.warning(f"Entity keyword search failed: {e}")
            return []

    async def keyword_search(self, query: str, limit: int = 10, *, strict: bool = False) -> list[dict]:
        """Keyword search using trigram similarity + exact substring match."""
        trgm_rows = []
        try:
            async with self.pool.acquire() as conn:
                # similarity = shared / union <= query trigrams / chunk trigrams, so a chunk with more than
                # query trigrams / threshold distinct trigrams cannot match and is never read.
                async with conn.transaction():
                    # The planner does not know that reading a chunk's trigrams is slow; without this it scans the table.
                    await conn.execute("SET LOCAL enable_seqscan = off")
                    trgm_rows = await conn.fetch(
                        """
                        SELECT document_id, chunk_index, content, title, doc_type, source_kind, source_content, rank_score
                        FROM (
                            SELECT *, similarity(content, $1) AS rank_score
                            FROM document_embeddings
                            WHERE cardinality(show_trgm(content)) <= ceil(cardinality(show_trgm($1)) / $3::float8)::int
                            OFFSET 0  -- keeps the subquery whole, so similarity runs once per chunk
                        ) candidates
                        WHERE rank_score >= $3::float8
                        ORDER BY rank_score DESC, document_id, chunk_index
                        LIMIT $2
                        """,
                        query, limit, KEYWORD_SIMILARITY_THRESHOLD,
                    )
                # Exact substring match (for IDs, account numbers, etc.)
                exact_rows = await conn.fetch(
                    """
                    SELECT document_id, chunk_index, content, title, doc_type, source_kind, source_content,
                           1.0::float AS rank_score
                    FROM document_embeddings
                    WHERE content ILIKE '%' || $1 || '%'
                    LIMIT $2
                    """,
                    _literal_substring(query), limit,
                )
                # Deduplicate by (document_id, chunk_index)
                seen = set()
                results = []
                for r in list(exact_rows) + list(trgm_rows):
                    key = (r["document_id"], r["chunk_index"])
                    if key not in seen:
                        seen.add(key)
                        results.append(dict(r))
                return results if strict else results[:limit]
        except Exception as e:
            if strict:
                raise SearchUnavailable(trgm_rows) from None
            logger.warning(f"Keyword search failed: {e}")
            return []

    async def get_last_sync(self):
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT last_sync_at FROM sync_state WHERE id = 1")
            return row["last_sync_at"] if row else None

    async def set_last_sync(self, ts):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_state SET last_sync_at = $1, updated_at = NOW() WHERE id = 1", ts
            )

    async def get_doc_hash(self, doc_id: int) -> Optional[str]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT content_hash FROM document_hashes WHERE document_id = $1", doc_id
            )
            return row["content_hash"] if row else None

    async def get_ingestion_fingerprints(self, doc_ids: list[int] | None = None) -> dict[int, str | None]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT document_id, ingestion_fingerprint FROM document_hashes "
                "WHERE $1::int[] IS NULL OR document_id = ANY($1::int[])", doc_ids)
            return {row["document_id"]: row["ingestion_fingerprint"] for row in rows}

    async def set_doc_hash(self, doc_id: int, content_hash: str, *, ingestion_fingerprint: str | None = None):
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO document_hashes (document_id, content_hash, ingestion_fingerprint, processed_at)
                VALUES ($1, $2, $3, NOW())
                ON CONFLICT (document_id) DO UPDATE
                SET content_hash = $2, ingestion_fingerprint = $3, processed_at = NOW()
                """,
                doc_id, content_hash, ingestion_fingerprint,
            )

    async def get_extraction_failures(self) -> dict[int, dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT document_id, fingerprint, attempts, last_failed_at FROM document_extraction_failures")
            return {row["document_id"]: dict(row) for row in rows}

    async def record_extraction_failure(self, doc_id: int, fingerprint: str, failed_at):
        """Count a failure of this fingerprint; a different fingerprint restarts the count."""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO document_extraction_failures (document_id, fingerprint, attempts, last_failed_at)
                VALUES ($1, $2, 1, $3)
                ON CONFLICT (document_id) DO UPDATE
                SET attempts = CASE WHEN document_extraction_failures.fingerprint = EXCLUDED.fingerprint
                                    THEN document_extraction_failures.attempts + 1 ELSE 1 END,
                    fingerprint = EXCLUDED.fingerprint, last_failed_at = EXCLUDED.last_failed_at
                """,
                doc_id, fingerprint, failed_at,
            )

    async def delete_extraction_failure(self, doc_id: int):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM document_extraction_failures WHERE document_id = $1", doc_id)

    async def delete_doc_hash(self, doc_id: int):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM document_hashes WHERE document_id = $1", doc_id)

    async def get_document_chunks(self, doc_id: int) -> list[dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT chunk_index, title, doc_type, content, created_at
                FROM document_embeddings
                WHERE document_id = $1
                ORDER BY chunk_index
                """,
                doc_id,
            )
            return [dict(r) for r in rows]

    async def get_document_processing_status(self, doc_id: int) -> dict:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT content_hash, processed_at FROM document_hashes WHERE document_id = $1",
                doc_id,
            )
            chunk_count = await conn.fetchval(
                "SELECT COUNT(*) FROM document_embeddings WHERE document_id = $1",
                doc_id,
            )
            feedback_count = await conn.fetchval(
                "SELECT COUNT(*) FROM document_feedback WHERE document_id = $1",
                doc_id,
            )
            open_feedback_count = await conn.fetchval(
                "SELECT COUNT(*) FROM document_feedback WHERE document_id = $1 AND status = 'open'",
                doc_id,
            )
            return {
                "processed": bool(row),
                "content_hash": row["content_hash"] if row else None,
                "processed_at": row["processed_at"].isoformat() if row else None,
                "chunk_count": chunk_count,
                "feedback_count": feedback_count,
                "open_feedback_count": open_feedback_count,
            }

    async def add_document_feedback(self, doc_id: int, reason: str, note: str = "") -> dict:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO document_feedback (document_id, reason, note)
                VALUES ($1, $2, $3)
                RETURNING *
                """,
                doc_id, reason, note,
            )
            return dict(row)

    async def get_document_feedback(self, doc_id: int) -> list[dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM document_feedback WHERE document_id = $1 ORDER BY created_at DESC, id DESC",
                doc_id,
            )
            return [dict(row) for row in rows]

    async def get_open_feedback_document_ids(self, doc_ids: list[int]) -> set[int]:
        if not doc_ids:
            return set()
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT DISTINCT document_id FROM document_feedback WHERE status = 'open' AND document_id = ANY($1::int[])",
                list(set(doc_ids)),
            )
            return {row["document_id"] for row in rows}

    async def resolve_document_feedback(self, doc_id: int, feedback_id: int, resolution: str,
                                        note: str, content_hash: str | None = None) -> dict | None:
        if resolution not in {"reindexed_and_reviewed", "dismissed_after_review"} or not note.strip():
            raise ValueError("A resolution type and review note are required")
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """UPDATE document_feedback
                   SET status = 'resolved', resolution = $3, resolution_note = $4,
                       resolved_at = NOW(), resolved_content_hash = $5
                   WHERE document_id = $1 AND id = $2 AND status = 'open'
                     AND ($3 != 'reindexed_and_reviewed' OR EXISTS (
                         SELECT 1 FROM document_hashes h
                         WHERE h.document_id = $1 AND h.content_hash = $5
                           AND h.processed_at > document_feedback.created_at
                     ))
                   RETURNING *""",
                doc_id, feedback_id, resolution, note.strip(), content_hash,
            )
            return dict(row) if row else None

    _REVIEW_SQL = """
        INSERT INTO entity_review_decisions (left_uuid, right_uuid, decision, note, left_identity, right_identity, provenance, identity_status, review_id, review_method)
        VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7, $8, $9, $10)
        ON CONFLICT (left_uuid, right_uuid, decision) DO UPDATE
        SET note = EXCLUDED.note, created_at = NOW(),
            left_identity = COALESCE(EXCLUDED.left_identity, entity_review_decisions.left_identity),
            right_identity = COALESCE(EXCLUDED.right_identity, entity_review_decisions.right_identity),
            provenance = EXCLUDED.provenance, identity_status = EXCLUDED.identity_status,
            review_id = COALESCE(EXCLUDED.review_id, entity_review_decisions.review_id),
            review_method = EXCLUDED.review_method
        RETURNING *
        """

    @staticmethod
    def _review_values(left_uuid: str, right_uuid: str, decision: str, note: str, *,
                       left_identity=None, right_identity=None, provenance="legacy_unknown",
                       identity_status="unassessed", review_id=None, review_method="legacy_unknown"):
        from app.entity_policy import EXPLICIT_REVIEW_METHOD
        if provenance == "human_review" and (review_method != EXPLICIT_REVIEW_METHOD or not review_id):
            raise ValueError("Human decision provenance requires explicit review origin and correlation ID")
        ordered = sorted([left_uuid, right_uuid])
        if ordered[0] != left_uuid:
            left_identity, right_identity = right_identity, left_identity
        return (*ordered, decision, note, json.dumps(left_identity) if left_identity else None,
                json.dumps(right_identity) if right_identity else None, provenance, identity_status,
                review_id, review_method)

    async def add_entity_review_decision(self, left_uuid: str, right_uuid: str, decision: str, note: str = "",
                                         **review) -> dict:
        values = self._review_values(left_uuid, right_uuid, decision, note, **review)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(self._REVIEW_SQL, *values)
            return self._decode_review_decision(row)

    async def record_group_review(self, identities: list[dict], review_id: str, note: str, *,
                                  review_method: str):
        """One transaction for every pair in a single human review."""
        keep = identities[0]
        values = [self._review_values(keep["uuid"], other["uuid"], "merged", note,
                                     left_identity=keep, right_identity=other, provenance="human_review",
                                     identity_status="active", review_id=review_id,
                                     review_method=review_method) for other in identities[1:]]
        async with self.pool.acquire() as conn:
            await conn.executemany(self._REVIEW_SQL, values)

    async def revert_group_review(self, review_id: str):
        """Withdraw this group's matching authority without creating a permanent split."""
        async with self.pool.acquire() as conn:
            await conn.execute("""UPDATE entity_review_decisions SET identity_status = 'reverted'
                                  WHERE review_id = $1 AND decision = 'merged'""", review_id)

    async def hydrate_entity_review_identities(self, row: dict, status: str):
        """Update exact historic row in place; do not reorder UUIDs or rewrite history."""
        if status not in {"active", "unresolved_legacy"}:
            raise ValueError("Unsupported identity assessment status")
        async with self.pool.acquire() as conn:
            result = await conn.execute("""UPDATE entity_review_decisions
                SET left_identity=COALESCE(left_identity,$4::jsonb),
                    right_identity=COALESCE(right_identity,$5::jsonb), identity_status=$6
                WHERE left_uuid=$1 AND right_uuid=$2 AND decision=$3""",
                row["left_uuid"], row["right_uuid"], row["decision"],
                json.dumps(row.get("left_identity")) if row.get("left_identity") else None,
                json.dumps(row.get("right_identity")) if row.get("right_identity") else None, status)
            if result == "UPDATE 0":
                raise ValueError("Legacy decision disappeared during identity assessment")

    @staticmethod
    def _decode_review_decision(row) -> dict:
        result = dict(row)
        for key in ("left_identity", "right_identity"):
            if isinstance(result.get(key), str):
                result[key] = json.loads(result[key])
        return result

    async def get_entity_review_decisions(self) -> list[dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM entity_review_decisions")
            return [self._decode_review_decision(r) for r in rows]

    async def preserve_alias_revocations(self, rows: list[dict]):
        """Append idempotent revocations without rewriting historical decisions.

        Ordinary positive review, reprocessing and policy changes cannot revoke
        these records. Any future reauthorization API must explicitly target the
        revocation and preserve its history; no implicit last-write-wins exists.
        """
        if not rows:
            return
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for row in rows:
                    if row.get("decision") != "alias_revoked":
                        raise ValueError("Expected alias revocation")
                    await conn.execute("""INSERT INTO entity_review_decisions
                        (left_uuid,right_uuid,decision,note,left_identity,right_identity,
                         provenance,identity_status,review_id,review_method)
                        VALUES($1,$2,'alias_revoked',$3,$4::jsonb,$5::jsonb,'alias_quarantine','active',$6,'alias_quarantine')
                        ON CONFLICT (left_uuid,right_uuid,decision) DO NOTHING""",
                        row["left_uuid"], row["right_uuid"], row["note"], json.dumps(row["left_identity"]),
                        json.dumps(row["right_identity"]), row["review_id"])

    async def insert_merge_journal(self, row: dict):
        """Idempotent for a retried graph transaction: the duplicate's vector row is
        captured on the first attempt and kept after that attempt deleted it."""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO entity_merge_journal (merge_id, review_id, primary_uuid, duplicate_uuid, decision,
                    review_method, before_image, after_image, risk_flags)
                VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb || jsonb_strip_nulls(jsonb_build_object('embedding',
                    (SELECT to_jsonb(e) FROM (SELECT entity_uuid, entity_name, entity_type, content,
                        embedding::text AS embedding, created_at FROM entity_embeddings WHERE entity_uuid = $4) e))),
                    $8::jsonb, $9::jsonb)
                ON CONFLICT (merge_id) DO UPDATE
                SET before_image = EXCLUDED.before_image || jsonb_strip_nulls(jsonb_build_object('embedding',
                        COALESCE(EXCLUDED.before_image->'embedding', entity_merge_journal.before_image->'embedding'))),
                    after_image = EXCLUDED.after_image, risk_flags = EXCLUDED.risk_flags""",
                row["merge_id"], row.get("review_id"), row["primary_uuid"], row["duplicate_uuid"], row["decision"],
                row["review_method"], json.dumps(row["before_image"]), json.dumps(row["after_image"]),
                json.dumps(row["risk_flags"]))

    async def get_merge_journal(self, merge_id: str) -> dict | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM entity_merge_journal WHERE merge_id = $1", merge_id)
        if not row:
            return None
        result = dict(row)
        for key in ("before_image", "after_image", "risk_flags"):
            if isinstance(result.get(key), str):
                result[key] = json.loads(result[key])
        return result

    async def set_merge_journal_status(self, merge_id: str, status: str, *, reverted_by: str | None = None,
                                       note: str | None = None):
        async with self.pool.acquire() as conn:
            result = await conn.execute("""UPDATE entity_merge_journal SET status = $2,
                    reverted_by = COALESCE($3, reverted_by), revert_note = COALESCE($4, revert_note),
                    reverted_at = CASE WHEN $2 IN ('reverted', 'conflict') THEN NOW() ELSE reverted_at END
                WHERE merge_id = $1""", merge_id, status, reverted_by, note)
            if result == "UPDATE 0":
                raise ValueError("Merge journal row disappeared")

    async def list_merge_journal(self, *, since=None, method: str | None = None,
                                 status: str | None = None) -> list[dict]:
        """Journal rows without their images, newest first."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT merge_id, review_id, primary_uuid, duplicate_uuid, decision, review_method, risk_flags,
                       status, created_at, reverted_at, reverted_by, revert_note,
                       (SELECT n->'props'->>'name' FROM jsonb_array_elements(before_image->'nodes') n
                        WHERE n->'props'->>'uuid' = primary_uuid) AS primary_name,
                       (SELECT n->'props'->>'name' FROM jsonb_array_elements(before_image->'nodes') n
                        WHERE n->'props'->>'uuid' = duplicate_uuid) AS duplicate_name,
                       jsonb_array_length(before_image->'edges') AS edge_count,
                       ARRAY(SELECT n->'props'->>'name' FROM jsonb_array_elements(before_image->'nodes') n
                             WHERE n->'props'->>'uuid' <> primary_uuid) AS duplicate_names
                FROM entity_merge_journal
                WHERE ($1::timestamptz IS NULL OR created_at >= $1) AND ($2::text IS NULL OR review_method = $2)
                  AND ($3::text IS NULL OR status = $3)
                ORDER BY created_at DESC LIMIT 100""", since, method, status)
        result = [dict(row) for row in rows]
        for row in result:
            if isinstance(row.get("risk_flags"), str):
                row["risk_flags"] = json.loads(row["risk_flags"])
        return result

    async def restore_merge_embedding(self, merge_id: str):
        """Put back the duplicate's vector row saved by the merge; a live row wins."""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO entity_embeddings (entity_uuid, entity_name, entity_type, content, embedding, created_at)
                SELECT e.entity_uuid, e.entity_name, e.entity_type, e.content, e.embedding::vector, e.created_at
                FROM entity_merge_journal j, jsonb_to_record(j.before_image->'embedding') AS e(
                    entity_uuid TEXT, entity_name TEXT, entity_type TEXT, content TEXT, embedding TEXT, created_at TIMESTAMPTZ)
                WHERE j.merge_id = $1 AND e.entity_uuid IS NOT NULL
                ON CONFLICT (entity_uuid) DO NOTHING""", merge_id)

    async def set_entity_review_decision_status(self, left_uuid: str, right_uuid: str, decision: str, status: str):
        """Change only the status; the upsert would also rewrite note and created_at."""
        ordered = sorted([left_uuid, right_uuid])
        async with self.pool.acquire() as conn:
            await conn.execute("""UPDATE entity_review_decisions SET identity_status = $4
                WHERE left_uuid = $1 AND right_uuid = $2 AND decision = $3""", ordered[0], ordered[1], decision, status)

    async def get_incomplete_document_ids(self, doc_ids: list[int]) -> set[int]:
        """Missing completion markers mean a replacement is pending or failed."""
        if not doc_ids:
            return set()
        async with self.pool.acquire() as conn:
            completed = await conn.fetch("SELECT document_id FROM document_hashes WHERE document_id = ANY($1::int[])", doc_ids)
        return set(doc_ids) - {r["document_id"] for r in completed}

    async def get_embedding_count(self) -> int:
        async with self.pool.acquire() as conn:
            return await conn.fetchval("SELECT COUNT(*) FROM document_embeddings")

    async def get_entity_embedding_count(self) -> int:
        async with self.pool.acquire() as conn:
            return await conn.fetchval("SELECT COUNT(*) FROM entity_embeddings")

    async def get_docs_with_embeddings_count(self) -> int:
        """Count distinct documents that have at least one embedding."""
        async with self.pool.acquire() as conn:
            return await conn.fetchval("SELECT COUNT(DISTINCT document_id) FROM document_embeddings")

    async def get_document_embedding_ids(self) -> set[int]:
        """Return all document IDs with at least one embedding chunk."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT DISTINCT document_id FROM document_embeddings")
            return {int(r["document_id"]) for r in rows}

    async def get_document_hash_ids(self) -> set[int]:
        """Return all document IDs with processing hashes."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT document_id FROM document_hashes")
            return {int(r["document_id"]) for r in rows}


embeddings_store = EmbeddingsStore()
