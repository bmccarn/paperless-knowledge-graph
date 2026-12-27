"""One archive read serves every page until a commit reaches the graph, using synthetic graph data only."""
import asyncio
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


class SimulatedLoop(asyncio.SelectorEventLoop):
    """Sleeps take no real time: the clock jumps to the next timer."""
    def __init__(self):
        super().__init__()
        self.now, select = 0, self._selector.select

        def jump(timeout=None):
            if timeout is None:
                raise RuntimeError('Every task waits and no timer is left')
            self.now += timeout
            return select(0)
        self._selector.select = jump

    def time(self):
        return self.now


def simulate(scenario):
    with asyncio.Runner(loop_factory=SimulatedLoop) as runner:
        runner.run(scenario)


class ArchiveReadTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = GraphStore()
        self.mentions, self.archive, self.bookmark, self.failure = MENTIONS, ARCHIVE, 'tx:1', None
        self.reads, self.waited = [], []
        # How long the next bookmark replies and archive reads take; later ones take no time.
        self.probe_times, self.read_times = [], []
        self.store.driver = MagicMock(close=AsyncMock())
        self.store.driver.session.side_effect = self.session
        owner = patch.object(self.store, 'get_owner_matches', AsyncMock(return_value=('found', 'owner', [])))
        owner.start()
        self.addCleanup(owner.stop)

    def session(self, bookmarks=None):
        session = AsyncMock()
        session.__aenter__.return_value = session

        async def run(query, **params):
            if query == 'RETURN 1':
                session.last_bookmarks.return_value = Bookmarks.from_raw_values([self.bookmark] if self.bookmark else [])
                if bookmarks is None:
                    await asyncio.sleep(self.probe_times.pop(0) if self.probe_times else 0)
                elif bookmarks.raw_values:
                    self.waited.append(set(bookmarks.raw_values))
                return rows([])
            if 'MATCH (d:Document) WHERE' in query:
                return rows([])
            self.reads.append(query)
            result = rows(self.mentions if ':MENTIONS' in query else self.archive)
            await asyncio.sleep(self.read_times.pop(0) if self.read_times else 0)
            if self.failure:
                raise self.failure
            return result
        session.run.side_effect = run
        return session

    def purge(self):
        self.mentions, self.bookmark = [item for item in MENTIONS if item['doc_id'] != 2], 'tx:2'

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

    async def test_two_cold_readers_each_read_and_the_next_reuses(self):
        pages = await asyncio.gather(self.store.get_mentions(), self.store.get_mentions())
        self.assertEqual(len(self.reads), 2)
        self.assertEqual([await self.store.get_mentions()] * 2, pages)
        self.assertEqual(len(self.reads), 2)

    def test_a_reader_waits_only_for_its_own_read(self):
        async def scenario():
            loop = asyncio.get_running_loop()
            self.probe_times, self.read_times = [1, 1], [1000, 10]
            slow = asyncio.create_task(self.store.get_mentions())
            await asyncio.sleep(5)
            started = loop.time()
            second = asyncio.create_task(self.store.get_mentions())
            await asyncio.sleep(5)
            self.purge()
            self.assertEqual((await second)['total'], 5)  # it began before the purge
            self.assertLessEqual(loop.time() - started, 1 + 10)
            await slow
        simulate(scenario())

    def test_a_request_after_a_purge_never_returns_purged_data(self):
        async def scenario():
            self.read_times = [100, 1]
            before = asyncio.create_task(self.store.get_mentions())
            await asyncio.sleep(5)
            self.purge()
            after = await self.store.get_mentions()
            self.assertNotIn(2, {item['doc_id'] for item in after['mentions']})
            self.assertEqual((await before)['total'], 5)
            # The older reader finished last and left the newer result in place.
            self.assertEqual(await self.store.get_mentions(), after)
            self.assertEqual(len(self.reads), 2)
        simulate(scenario())

    def test_a_delayed_older_bookmark_leaves_the_newer_result(self):
        async def scenario():
            self.probe_times = [100]
            before = asyncio.create_task(self.store.get_mentions())
            await asyncio.sleep(5)
            self.purge()
            after = await self.store.get_mentions()
            await before
            self.assertEqual(await self.store.get_mentions(), after)
            self.assertEqual(len(self.reads), 2)
        simulate(scenario())

    def test_commits_during_reads_are_read_again(self):
        async def scenario():
            for commit in range(2, 7):
                self.bookmark, self.read_times = f'tx:before {commit}', [10]
                reader = asyncio.create_task(self.store.get_mentions())
                await asyncio.sleep(5)
                self.mentions, self.bookmark = self.mentions + [mention(commit * 100, 'a')], f'tx:{commit}'
                await reader
                self.assertEqual((await self.store.get_mentions())['total'], 5 + commit - 1)
            self.assertEqual(len(self.reads), 10)
        simulate(scenario())

    def test_cancelled_readers_leave_no_task(self):
        async def scenario():
            for commit in range(40):
                self.bookmark, self.read_times = f'tx:{commit}', [1000]
                reader = asyncio.create_task(self.store.get_mentions())
                await asyncio.sleep(1)
                reader.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await reader
            self.assertEqual(len(self.reads), 40)
            self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})
        simulate(scenario())

    async def test_close_drops_the_kept_results(self):
        await self.store.get_mentions()
        await self.store.close()
        self.assertEqual(self.store._kept, {})

    def test_a_read_that_ends_after_close_keeps_nothing(self):
        async def scenario(route):
            self.read_times = [10]
            reader = asyncio.create_task(route())
            await asyncio.sleep(5)
            await self.store.close()
            await reader
            self.assertEqual(self.store._kept, {})
        for route in (self.store.get_mentions, self.store.get_relationships):
            with self.subTest(route=route.__name__):
                simulate(scenario(route))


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
