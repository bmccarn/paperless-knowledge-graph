import asyncio
import hashlib
import json
import logging
import time
from datetime import datetime

import httpx

from app.config import settings

logger = logging.getLogger(__name__)

SKIP_TAG_CACHE_TTL_SECONDS = 60


class ListingCancelled(Exception):
    """The caller's cancel event ended a listing read between a failed attempt and its retry."""


class PaperlessClient:
    def __init__(self):
        self.base_url = settings.paperless_url.rstrip("/")
        self.headers = {"Authorization": f"Token {settings.paperless_token}"}
        self._skip_tag_ids: set[int] | None = None
        self._skip_tag_ids_at = 0.0
        self._client: httpx.AsyncClient | None = None

    # A read makes at most this many requests. The wait before request n+1 is RETRY_BACKOFF_SECONDS * 2**(n-1).
    RETRY_ATTEMPTS = 3
    RETRY_BACKOFF_SECONDS = 0.5
    # Overload and gateway statuses that a later request can clear. Other statuses, such as 404, are permanent.
    RETRY_STATUSES = frozenset({429, 502, 503, 504})

    async def aclose(self) -> None:
        """Close the shared HTTP client; the next read opens a new one."""
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    async def _get(self, path: str, params: dict | None = None, cancel_event: asyncio.Event | None = None) -> dict:
        """GET one Paperless page, retrying a connection error or a transient status within RETRY_ATTEMPTS.

        A set `cancel_event` raises ListingCancelled before a request starts, in place of a retry and in place of a
        failure. It does not interrupt a request in flight.
        """
        # One client for every attempt: a retry after aclose() fails on the closed client and never opens a replacement.
        client = self._client
        if client is None:
            client = self._client = httpx.AsyncClient(timeout=30.0)
        for attempt in range(1, self.RETRY_ATTEMPTS + 1):
            if cancel_event is not None and cancel_event.is_set():
                raise ListingCancelled
            try:
                resp = await client.get(
                    f"{self.base_url}{path}",
                    headers=self.headers,
                    params=params,
                )
                # Checked before the reply is parsed, so a cancelled sync never fails on that reply's content.
                if cancel_event is not None and cancel_event.is_set():
                    raise ListingCancelled
                resp.raise_for_status()
                return resp.json()
            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                if cancel_event is not None and cancel_event.is_set():
                    raise ListingCancelled from exc
                # Only a dropped connection or an overload reply is transient. A timeout is not: the read already waited
                # its full timeout. Other transport errors, such as an unsupported URL scheme, are permanent.
                transient = (exc.response.status_code in self.RETRY_STATUSES if isinstance(exc, httpx.HTTPStatusError)
                             else isinstance(exc, (httpx.NetworkError, httpx.RemoteProtocolError)))
                if not transient or attempt == self.RETRY_ATTEMPTS:
                    raise
                logger.warning("Paperless GET %s failed (%s); retry %d of %d", path, exc.__class__.__name__,
                               attempt, self.RETRY_ATTEMPTS - 1)
                try:
                    await asyncio.wait_for((cancel_event or asyncio.Event()).wait(),
                                           self.RETRY_BACKOFF_SECONDS * 2 ** (attempt - 1))
                except asyncio.TimeoutError:
                    continue
                raise ListingCancelled from exc

    @staticmethod
    def _configured_skip_tag_names() -> set[str]:
        return {
            name.strip().lower()
            for name in settings.paperless_skip_tag_names.split(",")
            if name.strip()
        }

    async def get_documents(
        self, modified_after: datetime | None = None, page: int = 1, page_size: int = 50,
        cancel_event: asyncio.Event | None = None,
    ) -> dict:
        """Fetch documents from Paperless-ngx, ordered by most recently modified."""
        params = {"ordering": "-modified", "page": page, "page_size": page_size}
        if modified_after:
            params["modified__gt"] = modified_after.isoformat()
        return await self._get("/api/documents/", params=params, cancel_event=cancel_event)

    async def get_document_summary(self) -> dict:
        """Return Paperless document count and most recent document metadata."""
        data = await self.get_documents(page=1, page_size=1)
        latest = (data.get("results") or [None])[0]
        return {
            "count": data.get("count", 0),
            "latest": latest,
            "latest_modified": latest.get("modified") if latest else None,
            "latest_id": latest.get("id") if latest else None,
            "latest_title": latest.get("title") if latest else None,
        }

    async def get_document(self, doc_id: int) -> dict:
        """Fetch a single document by ID."""
        return await self._get(f"/api/documents/{doc_id}/")

    # The whole lookup, every batch included, ends after this many seconds; other requests keep their own timeout.
    VISIBILITY_SECONDS = 5.0

    async def visible_document_ids(self, doc_ids) -> set[int]:
        """The ids among `doc_ids` that Paperless lists for this token, in batches of 200.

        A batch that fails, that Paperless answers with a further page, or that is still waiting when the lookup
        ends confirms none of its ids. The lookup cancels the batches still waiting.
        """
        ids = sorted({int(doc_id) for doc_id in doc_ids})

        async def confirmed(batch: list[int]) -> set[int]:
            try:
                page = await self._get("/api/documents/", params={
                    "id__in": ",".join(map(str, batch)), "fields": "id", "page_size": len(batch)})
            except (httpx.HTTPError, ValueError):
                return set()
            results = page.get("results") if isinstance(page, dict) and not page.get("next") else None
            if not isinstance(results, list):
                return set()
            return {row["id"] for row in results if isinstance(row, dict) and type(row.get("id")) is int} & set(batch)

        batches = [asyncio.create_task(confirmed(ids[at:at + 200])) for at in range(0, len(ids), 200)]
        if not batches:
            return set()
        try:
            done, _ = await asyncio.wait(batches, timeout=self.VISIBILITY_SECONDS)
        finally:
            for batch in batches:
                batch.cancel()
            await asyncio.gather(*batches, return_exceptions=True)
        return set().union(*(batch.result() for batch in done if not batch.cancelled() and batch.exception() is None))

    async def should_purge_document(self, doc_id: int, *, skip_tag_ids: set[int] | None = None) -> bool:
        """Confirm deletion or a skip tag before purging a snapshot omission."""
        try:
            doc = await self.get_document(doc_id)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                return True
            raise
        if skip_tag_ids is None:
            skip_tag_ids = await self.get_skip_tag_ids()
        return self.has_any_tag(doc, skip_tag_ids)

    async def get_tags(self, page: int = 1, page_size: int = 100, cancel_event: asyncio.Event | None = None) -> dict:
        """Fetch Paperless tags."""
        return await self._get("/api/tags/", params={"page": page, "page_size": page_size}, cancel_event=cancel_event)

    async def get_all_tags(self, page_size: int = 100, cancel_event: asyncio.Event | None = None) -> list[dict]:
        """Fetch all Paperless tags, paginating automatically."""
        all_tags = []
        page = 1
        while True:
            data = await self.get_tags(page=page, page_size=page_size, cancel_event=cancel_event)
            results = data.get("results", [])
            all_tags.extend(results)
            if not data.get("next"):
                break
            page += 1
        return all_tags

    async def get_skip_tag_ids(self, *, refresh: bool = False, cancel_event: asyncio.Event | None = None) -> set[int]:
        """Resolve skip tags, caching successful lookups for at most 60 seconds."""
        now = time.monotonic()
        if not refresh and self._skip_tag_ids is not None and now - self._skip_tag_ids_at < SKIP_TAG_CACHE_TTL_SECONDS:
            return set(self._skip_tag_ids)

        configured_names = self._configured_skip_tag_names()
        if not configured_names:
            self._skip_tag_ids = set()
            self._skip_tag_ids_at = now
            return set()

        tags = await self.get_all_tags(cancel_event=cancel_event)
        resolved = set()
        for tag in tags:
            tag_name = str(tag.get("name") or "").strip().lower()
            tag_slug = str(tag.get("slug") or "").strip().lower()
            if tag_name in configured_names or tag_slug in configured_names:
                try:
                    resolved.add(int(tag["id"]))
                except (KeyError, TypeError, ValueError):
                    continue

        missing = configured_names - {
            str(tag.get("name") or "").strip().lower()
            for tag in tags
        } - {
            str(tag.get("slug") or "").strip().lower()
            for tag in tags
        }
        if missing:
            logger.warning("Configured Paperless skip tags not found: %s", ", ".join(sorted(missing)))

        self._skip_tag_ids = resolved
        self._skip_tag_ids_at = now
        return set(resolved)

    @staticmethod
    def has_any_tag(doc: dict, tag_ids: set[int]) -> bool:
        if not tag_ids:
            return False
        doc_tag_ids = set()
        for tag_id in doc.get("tags") or []:
            try:
                doc_tag_ids.add(int(tag_id))
            except (TypeError, ValueError):
                continue
        return bool(doc_tag_ids & tag_ids)

    def partition_indexable_documents(self, docs: list[dict], skip_tag_ids: set[int]) -> tuple[list[dict], list[dict]]:
        """Split Paperless docs into KG-indexable docs and docs held for review."""
        indexable = []
        held = []
        for doc in docs:
            if self.has_any_tag(doc, skip_tag_ids):
                held.append(doc)
            else:
                indexable.append(doc)
        return indexable, held

    # shortcut: a server slower than 120 ms per document sends no byte of a 250-document page within the 30 s read
    # timeout, so the listing fails; use smaller pages if one appears.
    async def get_all_documents(
        self, modified_after: datetime | None = None, page_size: int = 250,
        cancel_event: asyncio.Event | None = None,
    ) -> list[dict]:
        """Fetch all documents, paginating automatically."""
        all_docs = []
        page = 1
        while True:
            data = await self.get_documents(
                modified_after=modified_after,
                page=page,
                page_size=page_size,
                cancel_event=cancel_event,
            )
            results = data.get("results", [])
            all_docs.extend(results)
            if not data.get("next"):
                break
            page += 1
        return all_docs

    @staticmethod
    def content_hash(content: str) -> str:
        """Generate SHA-256 hash of document content."""
        return hashlib.sha256(content.encode("utf-8")).hexdigest()

    @staticmethod
    def ingestion_fingerprint(doc: dict) -> str:
        """Versioned derived-index identity, separate from the original OCR hash."""
        fields = {key: doc.get(key) for key in (
            "title", "created", "document_type", "correspondent", "storage_path",
            "archive_serial_number", "custom_fields")}
        fields["tags"] = sorted(doc.get("tags") or [], key=lambda value: json.dumps(value, sort_keys=True))
        fields["content_hash"] = PaperlessClient.content_hash(doc.get("content") or "")
        fields["index_policy"] = "source-origin-v2"
        from app.entity_policy import RESOLUTION_POLICY
        fields["resolution_policy"] = RESOLUTION_POLICY
        from app.extraction_evidence import RECONCILIATION_VERSION
        fields["reconciliation_version"] = RECONCILIATION_VERSION
        # A successful old-model extraction must not satisfy a new-model sync.
        # Keep the OCR hash independent for feedback/source revision identity.
        fields["extraction_model"] = settings.gemini_model
        return hashlib.sha256(json.dumps(fields, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


paperless_client = PaperlessClient()
