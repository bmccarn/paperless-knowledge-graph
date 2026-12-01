"""The real API on disposable PostgreSQL with a gated query engine, for the Ask restore browser check.

Opt in with a localhost STORAGE_TEST_DSN. The run uses its own schema and drops it on exit. Test-only routes:
POST /_test/release lets the held query finish; GET /_test/counts reports engine calls, query workers and saved turns.
"""

import argparse
import asyncio
import signal
import sys
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.runtime import configure_test_environment

configure_test_environment()

import asyncpg
import uvicorn

from app import conversations, main
from tests.test_ask_attempts import GatedEngine
from tests.test_storage_integrity import local_url


async def serve(port: int) -> None:
    dsn = local_url("STORAGE_TEST_DSN")
    schema = "ask_browser_" + uuid.uuid4().hex
    admin = await asyncpg.connect(dsn)
    await admin.execute(f"CREATE SCHEMA {schema}")
    await admin.close()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=6, server_settings={"search_path": schema})
    try:
        async with pool.acquire() as conn:
            await conn.execute(conversations.INIT_SQL)
        engine = GatedEngine()
        workers = []
        start_worker = main._start_background_worker

        def counted_worker(coro, eager=False):
            workers.append(1)
            return start_worker(coro, eager)

        @main.app.get("/_fixture")
        async def identity():
            return {"fixture": "paperless-ask-real-api-v1"}

        @main.app.post("/_test/release")
        async def release():
            engine.release.set()
            return {"released": True}

        @main.app.get("/_test/counts")
        async def counts():
            async with pool.acquire() as conn:
                rows = await conn.fetch("SELECT role, count(*) AS n FROM conversation_messages GROUP BY role")
            turns = {row["role"]: row["n"] for row in rows}
            return {"engine_calls": engine.calls, "workers": len(workers),
                    "user_turns": turns.get("user", 0), "answers": turns.get("assistant", 0)}

        with patch.object(conversations, "_pool", pool), patch.object(main, "query_engine", engine), \
                patch.object(conversations, "source_dates", AsyncMock(return_value={})), \
                patch.object(main, "_start_background_worker", counted_worker):
            # No lifespan: startup would connect to Neo4j, Redis and the model gateway, which this check does not use.
            # uvicorn re-raises the stop signal after shutdown; a no-op handler lets the schema cleanup below run.
            for stop in (signal.SIGINT, signal.SIGTERM):
                signal.signal(stop, lambda *_: None)
            server = uvicorn.Server(uvicorn.Config(main.app, host="127.0.0.1", port=port, lifespan="off", log_level="warning"))
            await server.serve()
            engine.release.set()
            for worker in list(main._background_workers):
                await asyncio.wait_for(worker, timeout=5)
    finally:
        await pool.close()
        admin = await asyncpg.connect(dsn)
        await admin.execute(f"DROP SCHEMA {schema} CASCADE")
        await admin.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    asyncio.run(serve(parser.parse_args().port))
