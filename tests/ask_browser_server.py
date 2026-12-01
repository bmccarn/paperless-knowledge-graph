"""The real API on disposable PostgreSQL with a gated query engine, for the Ask restore browser check.

Opt in with a localhost STORAGE_TEST_DSN. The run uses its own schema (or --schema, which a replacement process
reuses) and drops it on a graceful exit. Startup interrupts the attempts of earlier processes, as the API's startup does.
Test-only routes: POST /_test/release lets held queries finish and POST /_test/hold holds the next ones;
POST /_test/exit ends the process abruptly, without shutdown; GET /_test/counts reports engine calls, query workers,
saved turns and the last engine input.
"""

import argparse
import asyncio
import os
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


async def serve(port: int, schema: str | None) -> None:
    dsn = local_url("STORAGE_TEST_DSN")
    schema = schema or "ask_browser_" + uuid.uuid4().hex
    if not schema.isidentifier():
        raise ValueError("--schema must be an SQL identifier")
    admin = await asyncpg.connect(dsn)
    await admin.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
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

        @main.app.post("/_test/hold")
        async def hold():
            engine.release.clear()
            return {"held": True}

        @main.app.post("/_test/exit")
        async def exit_abruptly():
            # After the response is sent: no shutdown, so running workers and their attempts are simply lost.
            asyncio.get_running_loop().call_later(0.1, os._exit, 1)
            return {"exiting": True}

        @main.app.get("/_test/counts")
        async def counts():
            async with pool.acquire() as conn:
                rows = await conn.fetch("SELECT role, count(*) AS n FROM conversation_messages GROUP BY role")
            turns = {row["role"]: row["n"] for row in rows}
            last = engine.inputs[-1] if engine.inputs else None
            return {"engine_calls": engine.calls, "workers": len(workers),
                    "user_turns": turns.get("user", 0), "answers": turns.get("assistant", 0),
                    "last_input": last and {**last, "history": [m["content"] for m in last["history"] or []]}}

        with patch.object(conversations, "_pool", pool), patch.object(main, "query_engine", engine), \
                patch.object(conversations, "source_dates", AsyncMock(return_value={})), \
                patch.object(main, "_start_background_worker", counted_worker):
            await conversations.reconcile_prior_boots()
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
    parser.add_argument("--schema")
    args = parser.parse_args()
    asyncio.run(serve(args.port, args.schema))
