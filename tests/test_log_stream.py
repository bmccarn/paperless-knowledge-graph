"""A stalled log reader must not grow a queue without a bound."""
import asyncio
import logging
import unittest
from unittest.mock import patch

from tests.runtime import configure_test_environment
configure_test_environment()
from app import main


class LogStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_slow_listeners_keep_the_latest_buffer_and_disconnect(self):
        with patch.object(main, "_log_listeners", []), patch.object(main, "_log_buffer", main.deque(maxlen=500)):
            stream = await main.stream_logs()
            handler = main.BufferLogHandler()
            for n in range(2500):
                handler.emit(logging.LogRecord("synthetic", logging.INFO, "", 0, "line %s", (n,), None))
            _, lines, _ = main._log_listeners[0]
            try:
                first = await anext(stream.body_iterator)
                self.assertIn("line 2000", first)
                self.assertEqual(len(lines), 499)
            finally:
                await stream.body_iterator.aclose()
            self.assertFalse(main._log_listeners)

    async def test_worker_thread_can_wake_a_waiting_reader(self):
        with patch.object(main, "_log_listeners", []), patch.object(main, "_log_buffer", main.deque(maxlen=500)):
            stream = await main.stream_logs()
            reader = asyncio.create_task(anext(stream.body_iterator))
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            handler = main.BufferLogHandler()
            record = logging.LogRecord("synthetic", logging.WARNING, "", 0, "worker warning", (), None)
            try:
                await asyncio.to_thread(handler.handle, record)
                self.assertIn("worker warning", await asyncio.wait_for(reader, timeout=1))
            finally:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)
                await stream.body_iterator.aclose()
            self.assertFalse(main._log_listeners)

    async def test_error_level_includes_critical_messages(self):
        with patch.object(main, "_log_buffer", [
            {"level": level} for level in ["WARNING", "ERROR", "CRITICAL"]
        ]):
            results = await main.get_logs(level="ERROR")
            self.assertEqual(results["lines"], [{"level": "ERROR"}, {"level": "CRITICAL"}])
