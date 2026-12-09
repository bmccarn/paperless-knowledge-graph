"""Document detail status codes through the full ASGI application, using synthetic stores only."""
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from tests.runtime import configure_test_environment
configure_test_environment()
from app import main


def paperless_error(status, text="upstream secret text"):
    request = httpx.Request("GET", "http://paperless.invalid/api/documents/9/")
    return httpx.HTTPStatusError(text, request=request, response=httpx.Response(status, request=request))


class DocumentDetailTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, paperless=None, graph=None):
        paperless = paperless if paperless is not None else {"id": 9, "title": "Synthetic lease"}
        stores = {
            main.paperless_client: {"get_document": paperless},
            main.graph_store: {"get_document_detail_graph": graph if graph is not None else {"entities": []}},
            main.embeddings_store: {"get_document_chunks": [], "get_document_processing_status": {"processed": True},
                                    "get_document_feedback": []},
        }
        patches = []
        for target, methods in stores.items():
            for name, result in methods.items():
                fake = AsyncMock(side_effect=result) if isinstance(result, Exception) else AsyncMock(return_value=result)
                patches.append(patch.object(target, name, fake))
        for p in patches:
            p.start()
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                return await client.get("/document/9/detail")
        finally:
            for p in patches:
                p.stop()

    async def test_a_missing_document_is_404_without_upstream_text(self):
        response = await self.get(paperless=paperless_error(404))
        self.assertEqual((response.status_code, response.json()), (404, {"detail": "Document not found."}))

    async def test_unrelated_failures_are_a_safe_500(self):
        failures = (paperless_error(500), paperless_error(403), httpx.ConnectError("upstream secret text"))
        for failure in failures:
            response = await self.get(paperless=failure)
            self.assertEqual((response.status_code, response.json()), (500, {"detail": "The document could not be loaded. Please try again."}), failure)
        store_failure = await self.get(graph=RuntimeError("upstream secret text"))
        self.assertEqual((store_failure.status_code, store_failure.json()), (500, {"detail": "The document could not be loaded. Please try again."}))

    async def test_an_existing_document_keeps_its_detail_payload(self):
        response = await self.get()
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {
            "paperless": {"id": 9, "title": "Synthetic lease"}, "graph": {"entities": []}, "chunks": [],
            "processing": {"processed": True}, "feedback": []})


if __name__ == "__main__":
    unittest.main()
