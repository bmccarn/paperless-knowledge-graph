"""Paperless reads share one HTTP client and retry transient failures a bounded number of times."""
import asyncio
import time
import unittest
from unittest.mock import patch

import httpx

from tests.runtime import configure_test_environment
configure_test_environment()
from app.paperless import ListingCancelled, PaperlessClient


def paperless(handle):
    client = PaperlessClient()
    client.RETRY_BACKOFF_SECONDS = 0
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    return client


class PaperlessRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_transient_503_on_page_three_is_retried_and_every_page_is_returned_once(self):
        calls = []

        def handle(request):
            page = int(request.url.params['page'])
            calls.append(page)
            if page == 3 and calls.count(3) == 1:
                return httpx.Response(503)
            return httpx.Response(200, json={
                'results': [{'id': page}], 'next': 'more' if page < 4 else None})

        client = paperless(handle)
        docs = await client.get_all_documents()
        self.assertEqual([doc['id'] for doc in docs], [1, 2, 3, 4])
        self.assertEqual(calls, [1, 2, 3, 3, 4])

    async def test_a_transport_error_is_retried(self):
        calls = []

        def handle(request):
            calls.append(request)
            if len(calls) == 1:
                raise httpx.ConnectError('down', request=request)
            return httpx.Response(200, json={'id': 7})

        self.assertEqual(await paperless(handle).get_document(7), {'id': 7})
        self.assertEqual(len(calls), 2)

    async def test_a_timeout_is_not_retried(self):
        calls = []

        def handle(request):
            calls.append(request)
            raise httpx.ReadTimeout('slow', request=request)

        with self.assertRaises(httpx.ReadTimeout):
            await paperless(handle).get_document(7)
        self.assertEqual(len(calls), 1)

    async def test_a_permanent_transport_error_is_not_retried(self):
        calls = []

        def handle(request):
            calls.append(request)
            raise httpx.UnsupportedProtocol('bad scheme', request=request)

        with self.assertRaises(httpx.UnsupportedProtocol):
            await paperless(handle).get_document(7)
        self.assertEqual(len(calls), 1)

    async def test_a_cancel_wins_over_a_reply_that_cannot_be_decoded(self):
        cancel = asyncio.Event()

        def handle(request):
            cancel.set()
            return httpx.Response(200, headers={'content-encoding': 'gzip'}, content=b'not gzip')

        with self.assertRaises(ListingCancelled):
            await paperless(handle).get_documents(cancel_event=cancel)

    async def test_a_cancel_before_the_reply_is_parsed_wins_over_malformed_content(self):
        cancel = asyncio.Event()

        def handle(request):
            cancel.set()
            return httpx.Response(200, content=b'not json')

        with self.assertRaises(ListingCancelled):
            await paperless(handle).get_documents(cancel_event=cancel)

    async def test_a_permanent_404_is_not_retried(self):
        calls = []

        def handle(request):
            calls.append(request)
            return httpx.Response(404)

        with self.assertRaises(httpx.HTTPStatusError) as caught:
            await paperless(handle).get_document(7)
        self.assertEqual(caught.exception.response.status_code, 404)
        self.assertEqual(len(calls), 1)

    async def test_a_repeated_transient_failure_stops_at_the_attempt_limit(self):
        calls = []

        def handle(request):
            calls.append(request)
            return httpx.Response(503)

        with self.assertRaises(httpx.HTTPStatusError) as caught:
            await paperless(handle).get_document(7)
        self.assertEqual(caught.exception.response.status_code, 503)
        self.assertEqual(len(calls), PaperlessClient.RETRY_ATTEMPTS)

    async def test_cancelling_a_read_during_the_backoff_stops_it(self):
        calls = []

        def handle(request):
            calls.append(request)
            return httpx.Response(503)

        client = paperless(handle)
        client.RETRY_BACKOFF_SECONDS = 60
        read = asyncio.create_task(client.get_document(7))
        async with asyncio.timeout(2):
            while not calls:
                await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        read.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await read
        self.assertEqual(len(calls), 1)

    async def test_a_cancel_between_the_failure_and_its_retry_stops_the_retry(self):
        calls = []

        def handle(request):
            calls.append(request)
            return httpx.Response(503)

        client = paperless(handle)
        client.RETRY_BACKOFF_SECONDS = 60
        cancel = asyncio.Event()
        read = asyncio.create_task(client.get_all_documents(cancel_event=cancel))
        async with asyncio.timeout(2):
            while not calls:
                await asyncio.sleep(0)
        await asyncio.sleep(0.05)
        cancel.set()
        with self.assertRaises(ListingCancelled):
            await asyncio.wait_for(read, 2)
        self.assertEqual(len(calls), 1)

    async def test_a_cancel_that_is_already_set_starts_no_request(self):
        calls = []

        def handle(request):
            calls.append(request)
            return httpx.Response(503)

        client = paperless(handle)
        client.RETRY_BACKOFF_SECONDS = 60
        cancel = asyncio.Event()
        cancel.set()
        with self.assertRaises(ListingCancelled):
            await client.get_documents(cancel_event=cancel)
        self.assertEqual(calls, [])

    async def test_a_cancel_during_the_last_request_replaces_its_failure_and_blocks_the_next_page(self):
        cancel = asyncio.Event()
        calls = []

        def handle(request):
            calls.append(int(request.url.params['page']))
            if len(calls) == PaperlessClient.RETRY_ATTEMPTS:
                cancel.set()  # Cancel arrives while the last allowed attempt is in flight
            return httpx.Response(503)

        with self.assertRaises(ListingCancelled):
            await paperless(handle).get_all_documents(cancel_event=cancel)
        self.assertEqual(len(calls), PaperlessClient.RETRY_ATTEMPTS)

        cancel, calls = asyncio.Event(), []

        def pages(request):
            calls.append(int(request.url.params['page']))
            cancel.set()
            return httpx.Response(200, json={'results': [{'id': 1}], 'next': 'more'})

        with self.assertRaises(ListingCancelled):
            await paperless(pages).get_all_documents(cancel_event=cancel)
        self.assertEqual(calls, [1])

    async def test_a_cancel_replaces_a_permanent_error_too(self):
        cancel = asyncio.Event()

        def handle(request):
            cancel.set()
            return httpx.Response(404)

        with self.assertRaises(ListingCancelled):
            await paperless(handle).get_documents(cancel_event=cancel)

    async def test_reads_reuse_one_client_and_aclose_closes_it(self):
        client = PaperlessClient()
        client.base_url = 'http://paperless.test'
        self.assertIsNone(client._client)
        await client.aclose()  # closing a client that never opened is harmless
        client._client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})))
        shared = client._client
        await client.get_document(1)
        await client.get_document(2)
        self.assertIs(client._client, shared)
        await client.aclose()
        self.assertTrue(shared.is_closed)
        self.assertIsNone(client._client)

    async def test_the_first_read_opens_one_client_that_later_reads_reuse(self):
        real = httpx.AsyncClient
        opened = []

        def open_client(**kwargs):
            opened.append(kwargs)
            return real(transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})))

        client = PaperlessClient()
        with patch('app.paperless.httpx.AsyncClient', side_effect=open_client):
            await asyncio.gather(client.get_document(1), client.get_document(2))
            await client.get_document(3)
        self.assertEqual(len(opened), 1)
        await client.aclose()

    async def test_a_retry_after_aclose_fails_and_opens_no_replacement_client(self):
        calls, opened = [], []

        def handle(request):
            calls.append(request)
            return httpx.Response(503)

        real = httpx.AsyncClient
        client = PaperlessClient()
        client.RETRY_BACKOFF_SECONDS = 0.05

        def open_client(**kwargs):
            opened.append(kwargs)
            return real(transport=httpx.MockTransport(handle))

        with patch('app.paperless.httpx.AsyncClient', side_effect=open_client):
            read = asyncio.create_task(client.get_document(7))
            async with asyncio.timeout(2):
                while not calls:
                    await asyncio.sleep(0)
            await client.aclose()
            with self.assertRaises(RuntimeError):  # httpx: the client has been closed
                await read
        self.assertEqual(len(opened), 1)
        self.assertIsNone(client._client)

    async def test_the_visibility_deadline_still_ends_a_lookup_that_keeps_failing(self):
        client = paperless(lambda request: httpx.Response(503))
        client.RETRY_BACKOFF_SECONDS = 60
        client.VISIBILITY_SECONDS = 0.05
        started = time.monotonic()
        found = await asyncio.wait_for(client.visible_document_ids([1, 2]), 2)
        self.assertEqual(found, set())
        self.assertLess(time.monotonic() - started, 1)


if __name__ == '__main__':
    unittest.main()
