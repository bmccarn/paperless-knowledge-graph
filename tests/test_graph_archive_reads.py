"""One archive read serves every page until a commit reaches the graph, using synthetic graph data only."""
import asyncio
import gc
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from neo4j import Bookmarks
from neo4j.exceptions import ServiceUnavailable

from tests.runtime import configure_test_environment
configure_test_environment()
from app.graph import GraphStore
from tests.test_graph_mentions import MENTIONS, mention
from tests.test_graph_relationships import ARCHIVE, row, rows


class ArchiveReadTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = GraphStore()
        self.mentions, self.archive, self.bookmark, self.failure = MENTIONS, ARCHIVE, 'tx:1', None
        self.reads, self.waited = [], []
        self.store.driver = MagicMock()
        self.store.driver.session.side_effect = self.session
        owner = patch.object(self.store, 'get_owner_matches', AsyncMock(return_value=('found', 'owner', [])))
        owner.start()
        self.addCleanup(owner.stop)

    def session(self, bookmarks=None):
        session = AsyncMock()
        session.__aenter__.return_value = session
        session.last_bookmarks.return_value = Bookmarks.from_raw_values([self.bookmark] if self.bookmark else [])

        async def run(query, **params):
            if query == 'RETURN 1':
                if bookmarks:
                    self.waited.append(set(bookmarks.raw_values))
                return rows([])
            if 'MATCH (d:Document) WHERE' in query:
                return rows([])
            self.reads.append(query)
            result = rows(self.mentions if ':MENTIONS' in query else self.archive)
            await asyncio.sleep(0)
            if self.failure:
                raise self.failure
            return result
        session.run.side_effect = run
        return session

    async def walk(self, read, key, **filters):
        pages, after = [], ''
        while after is not None:
            pages.append(await read(after=after, limit=2, **filters))
            after = pages[-1]['next']
        return [item['key'] for page in pages for item in page[key]], len(pages)

    async def test_a_walk_reads_the_archive_once_whatever_the_filters(self):
        self.assertEqual(await self.walk(self.store.get_mentions, 'mentions'),
                         (['10~d', '1~a', '1~c', '2~a', '2~owner'], 3))
        self.assertEqual(await self.walk(self.store.get_mentions, 'mentions', owner_hidden=True),
                         (['10~d', '1~a', '1~c', '2~a'], 2))
        self.assertEqual(len(self.reads), 1)
        self.assertEqual((await self.walk(self.store.get_relationships, 'relationships'))[1], 2)
        self.assertEqual(await self.walk(self.store.get_relationships, 'relationships', support='inferred'),
                         (['a~PAID_TO~b'], 1))
        self.assertEqual(len(self.reads), 2)
        # Each archive read first waited for the transaction that its bookmark names.
        self.assertEqual(self.waited, [{'tx:1'}, {'tx:1'}])

    async def test_a_commit_between_pages_shows_on_the_next_page(self):
        first = await self.store.get_mentions(limit=2)
        self.mentions, self.bookmark = [item for item in MENTIONS if item['doc_id'] != 2], 'tx:2'
        second = await self.store.get_mentions(limit=2, after=first['next'])
        self.assertEqual([item['key'] for item in second['mentions']], ['1~c'])
        self.assertNotEqual((second['version'], second['total']), (first['version'], first['total']))
        self.assertEqual(len(self.reads), 2)
        before = await self.store.get_relationships()
        self.archive, self.bookmark = ARCHIVE + [row('b', 'PAID_TO', 'a', source_doc=8)], 'tx:3'
        after = await self.store.get_relationships()
        self.assertEqual((before['total'], after['total']), (4, 5))

    async def test_an_owner_setting_change_reads_again(self):
        await self.store.get_mentions()
        with patch('app.graph.settings.owner_aliases', 'Synthetic other name'):
            await self.store.get_mentions()
        self.assertEqual(len(self.reads), 2)

    async def test_readers_at_once_share_one_read_and_one_may_leave(self):
        leaving = asyncio.create_task(self.store.get_mentions())
        while not self.reads:
            await asyncio.sleep(0)
        others = [asyncio.create_task(self.store.get_mentions()) for _ in range(3)]
        await asyncio.sleep(0)
        leaving.cancel()
        self.assertEqual({page['total'] for page in await asyncio.gather(*others)}, {5})
        self.assertEqual(len(self.reads), 1)

    async def test_a_failed_read_or_a_missing_bookmark_is_not_kept(self):
        self.failure = ServiceUnavailable('down')
        with self.assertRaises(ServiceUnavailable):
            await self.store.get_mentions()
        self.failure = None
        self.assertEqual((await self.store.get_mentions())['total'], 5)
        self.bookmark, self.mentions = None, MENTIONS + [mention(3, 'c')]
        self.assertEqual((await self.store.get_mentions())['total'], 6)
        self.mentions = MENTIONS
        self.assertEqual((await self.store.get_mentions())['total'], 5)

    async def blocked_reader(self):
        """A reader whose archive read started and waits; `finish(error)` ends that read with the data it started with."""
        release, started, read = asyncio.Event(), asyncio.Event(), self.store._read_mentions
        outcome = []

        async def slow():
            result = await read()
            started.set()
            await release.wait()
            if outcome[0]:
                raise outcome[0]
            return result

        def finish(error=None):
            outcome.append(error)
            release.set()
        with patch.object(self.store, '_read_mentions', slow):
            reader = asyncio.create_task(self.store.get_mentions())
            await started.wait()
        return reader, finish

    async def leave(self, reader):
        reader.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await reader

    def purge(self):
        self.mentions, self.bookmark = [item for item in MENTIONS if item['doc_id'] != 2], 'tx:2'

    async def test_a_request_after_a_purge_never_joins_an_older_read(self):
        before, finish = await self.blocked_reader()
        self.purge()
        after = await asyncio.wait_for(self.store.get_mentions(), 5)
        self.assertNotIn(2, {item['doc_id'] for item in after['mentions']})
        finish()
        self.assertEqual((await before)['total'], 5)
        self.assertEqual(await self.store.get_mentions(), after)
        self.assertEqual(len(self.reads), 2)

    async def test_a_late_failure_leaves_the_newer_result(self):
        before, finish = await self.blocked_reader()
        self.purge()
        after = await self.store.get_mentions()
        finish(ServiceUnavailable('down'))
        with self.assertRaises(ServiceUnavailable):
            await before
        self.assertEqual(await self.store.get_mentions(), after)
        self.assertEqual(len(self.reads), 2)

    async def test_close_ends_every_read_before_the_driver(self):
        ended, read = [], self.store._read_mentions
        started = asyncio.Event()

        async def slow():
            await read()
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                ended.append('read')
        self.store.driver.close = AsyncMock(side_effect=lambda: ended.append('driver'))
        with patch.object(self.store, '_read_mentions', slow):
            for bookmark in ('tx:1', 'tx:2'):  # the second read supersedes the first
                self.bookmark = bookmark
                started.clear()
                reader = asyncio.create_task(self.store.get_mentions())
                await started.wait()
                await self.leave(reader)
            await self.store.close()
        self.assertEqual(ended, ['read', 'read', 'driver'])

    async def test_a_failure_after_every_reader_left_is_not_logged(self):
        logged = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: logged.append(context['message']))
        reader, finish = await self.blocked_reader()
        await self.leave(reader)
        finish(ServiceUnavailable('down'))
        for _ in range(5):
            await asyncio.sleep(0)
        gc.collect()
        self.assertEqual(logged, [])
        self.assertEqual((await self.store.get_mentions())['total'], 5)


TEST_URI = os.environ.get('NEO4J_TEST_URI', '')


@unittest.skipUnless(TEST_URI, 'Set NEO4J_TEST_URI to a disposable localhost Bolt URI')
class Neo4jArchiveReadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from urllib.parse import urlparse
        from neo4j import AsyncGraphDatabase
        if urlparse(TEST_URI).hostname not in {'localhost', '127.0.0.1'}:
            raise ValueError('Archive read tests require a disposable localhost database')
        self.store, self.writer = GraphStore(), GraphStore()
        self.store.driver = AsyncGraphDatabase.driver(TEST_URI, auth=None)
        self.writer.driver = AsyncGraphDatabase.driver(TEST_URI, auth=None)
        async with self.writer.driver.session() as session:
            await (await session.run('''
                UNWIND [952990001, 952990002] AS id
                CREATE (:Document {uuid: 'archive-reads-doc-' + id, paperless_id: id})
                       -[:MENTIONS {source_doc: id}]->(:Organization {uuid: 'archive-reads-' + id, name: 'Synthetic'})
            ''')).consume()

    async def asyncTearDown(self):
        async with self.writer.driver.session() as session:
            await (await session.run("MATCH (n) WHERE n.uuid STARTS WITH 'archive-reads-' DETACH DELETE n")).consume()
        await self.store.close()
        await self.writer.close()

    async def test_a_purge_by_another_client_is_on_the_next_page(self):
        reads = AsyncMock(side_effect=self.store._read_mentions)
        with patch.object(self.store, '_read_mentions', reads):
            for _ in range(3):
                page = await self.store.get_mentions()
            self.assertTrue({952990001, 952990002} <= {item['doc_id'] for item in page['mentions']})
            self.assertEqual(reads.await_count, 1)
            async with self.writer.driver.session() as session:
                await (await session.run('MATCH (d:Document {paperless_id: 952990001}) DETACH DELETE d')).consume()
            page = await self.store.get_mentions()
        self.assertNotIn(952990001, {item['doc_id'] for item in page['mentions']})
        self.assertIn(952990002, {item['doc_id'] for item in page['mentions']})


if __name__ == '__main__':
    unittest.main()
