#!/usr/bin/env python3
"""Count Redis round trips and elapsed time for RedisCache reads and writes.

Run against a disposable local Redis only:
  python3 -m scripts.measure_redis_cache --redis-url redis://127.0.0.1:6379/15
"""

from __future__ import annotations

import argparse
import statistics
import time
from urllib.parse import urlparse
import uuid

from tests.runtime import configure_test_environment  # noqa: E402

configure_test_environment()
from app.cache import CorpusGeneration, RedisCache  # noqa: E402

PREFIX = "measure-redis-cache"
VALUE = {"answer": "x" * 2000, "sources": list(range(20))}


class CountingRedis:
    """Counts commands the client sends to Redis. Each command is one network round trip."""

    def __init__(self, client):
        self._client = client
        self.commands = self.errors = 0

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr

        def counted(*args, **kwargs):
            self.commands += 1
            try:
                return attr(*args, **kwargs)
            except Exception:
                self.errors += 1  # RedisCache swallows errors, so record them here
                raise
        return counted


def measure(label, redis, operation, iterations):
    redis.commands = 0
    durations = []
    for index in range(iterations):
        started = time.perf_counter()
        operation(index)
        durations.append((time.perf_counter() - started) * 1e6)
    if redis.errors:
        raise SystemExit(f"{label}: {redis.errors} Redis command(s) failed; no result")
    durations.sort()
    print(f"{label:<22} round_trips/op={redis.commands / iterations:.2f}  "
          f"mean={statistics.fmean(durations):7.1f}us  p50={durations[len(durations) // 2]:7.1f}us  "
          f"p95={durations[int(len(durations) * .95)]:7.1f}us")
    return redis.commands / iterations, statistics.fmean(durations)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", required=True)
    parser.add_argument("--iterations", type=int, default=2000)
    args = parser.parse_args()
    if urlparse(args.redis_url).hostname not in {"127.0.0.1", "localhost"}:
        parser.error("measure against a disposable local Redis only")

    import redis
    raw = redis.Redis.from_url(args.redis_url)
    counted = CountingRedis(raw)
    # A fresh prefix per run keeps concurrent runs and other keys out of this run's cleanup.
    prefix = f"{PREFIX}-{uuid.uuid4().hex}"
    cache, n = RedisCache(counted, prefix), args.iterations
    try:
        cache.clear()
        cache.set("warm", VALUE)
        if cache.get("warm") != VALUE:
            raise SystemExit("fixture write failed; check the Redis server")
        print(f"redis {raw.info('server')['redis_version']}, {n} iterations per operation, key prefix {prefix}")
        measure("PING (floor)", counted, lambda i: counted.ping(), n)
        measure("get hit", counted, lambda i: cache.get("warm"), n)
        measure("get miss", counted, lambda i: cache.get(f"absent-{i}"), n)
        measure("set", counted, lambda i: cache.set(f"key-{i}", VALUE), n)
        measure("set ttl=0 (evict)", counted, lambda i: cache.set(f"key-{i}", None, ttl=0), n)
        measure("clear", counted, lambda i: cache.clear(), n)
        generation = CorpusGeneration(counted)
        measure("corpus generation get", counted, lambda i: generation.get(), n)
    finally:
        keys = list(raw.scan_iter(match=f"{prefix}:*"))
        if keys:
            raw.delete(*keys)
        raw.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
