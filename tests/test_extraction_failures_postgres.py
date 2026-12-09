"""Extraction failure state against a disposable PostgreSQL schema (opt in)."""

import os
import unittest
from datetime import datetime, timezone

import asyncpg

from tests.runtime import configure_test_environment

configure_test_environment()

from app.embeddings import EmbeddingsStore, INIT_SQL

FAILED_AT = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)


@unittest.skipUnless(os.environ.get("FEEDBACK_TEST_DSN"), "Set FEEDBACK_TEST_DSN to a disposable PostgreSQL instance")
class ExtractionFailuresPostgresTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        dsn = os.environ["FEEDBACK_TEST_DSN"]
        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute("CREATE SCHEMA IF NOT EXISTS extraction_failures_test")
            await connection.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")
            await connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            extension_schemas = await connection.fetch("SELECT DISTINCT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname IN ('vector','pg_trgm')")
            self.search_path = ",".join(['extraction_failures_test', *['"' + row["nspname"].replace('"', '""') + '"' for row in extension_schemas], 'public'])
        finally:
            await connection.close()
        self.dsn = dsn
        self.store = await self.open_store()
        async with self.store.pool.acquire() as connection:
            await connection.execute(INIT_SQL)
            await connection.execute("TRUNCATE document_extraction_failures, document_hashes")

    async def open_store(self):
        store = EmbeddingsStore()
        store.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=2, server_settings={"search_path": self.search_path})
        return store

    async def asyncTearDown(self):
        await self.store.close()

    async def test_count_resets_on_a_new_fingerprint_survives_a_restart_and_clears_on_completion(self):
        for _ in range(3):
            await self.store.record_extraction_failure(9201, "fp-a", FAILED_AT)
        restarted = await self.open_store()
        self.addAsyncCleanup(restarted.close)
        self.assertEqual(
            await restarted.get_extraction_failures(),
            {9201: {"document_id": 9201, "fingerprint": "fp-a", "attempts": 3, "last_failed_at": FAILED_AT}})
        await restarted.record_extraction_failure(9201, "fp-b", FAILED_AT)
        self.assertEqual((await restarted.get_extraction_failures())[9201]["attempts"], 1)
        await restarted.record_extraction_failure(9202, "fp-a", FAILED_AT)
        await restarted.set_doc_hash(9201, "hash", ingestion_fingerprint="fp-b")
        self.assertEqual(set(await restarted.get_extraction_failures()), {9202})
        await restarted.delete_extraction_failure(9202)
        self.assertEqual(await restarted.get_extraction_failures(), {})


if __name__ == "__main__":
    unittest.main()
