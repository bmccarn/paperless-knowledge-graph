# Redis cache round trips

Issue [#64](https://github.com/bmccarn/paperless-knowledge-graph/issues/64). Measured at `b08dfc1`, after the query concurrency work in #238.

## Result

No code change. `RedisCache` spends two Redis round trips on each `get` and `set`: one to read the namespace key, one for the value. The extra read costs about 70 µs on loopback. A single-round-trip alternative gained between −38 µs and +92 µs per read in the one-off probe below. The answer path takes seconds, so the saving does not justify a second code path.

## Method

`scripts/measure_redis_cache.py` runs each operation 2,000 times against a disposable local Redis 7.4 (`redis:7-alpine`, loopback only, redis-py 8.1.0). A wrapper counts the commands the client sends. Each command is one round trip, because the cache uses no pipelines. Each run writes under its own random key prefix and deletes only that prefix on exit, so concurrent runs and other keys on the same Redis are left alone. The server's own `INFO commandstats` agreed with the wrapper on a 100-iteration run (703 `GET`, 101 `SETEX`, 101 `INCRBY`, 101 `DEL`, 100 `PING`; the `DEL` count is 100 evictions and one cleanup).

```
python3 -m scripts.measure_redis_cache --redis-url redis://127.0.0.1:6379/15
```

## Baseline

Two consecutive runs. The 2 KB JSON value is the same in every run.

| Operation | Round trips | Mean, run 1 | Mean, run 2 |
| --- | --- | --- | --- |
| `PING` (floor for one round trip) | 1 | 76 µs | 99 µs |
| `get`, hit | 2 | 221 µs | 204 µs |
| `get`, miss | 2 | 150 µs | 191 µs |
| `set` | 2 | 237 µs | 318 µs |
| `set` with `ttl=0` (evict) | 2 | 151 µs | 188 µs |
| `clear` | 1 | 71 µs | 106 µs |
| `CorpusGeneration.get` | 1 | 62 µs | 128 µs |

The delivery check calls `CorpusGeneration.get` once. It already costs one round trip.

## Alternative that was measured and not kept

A Lua script can read the namespace and the value in one `EVALSHA`. A throwaway probe, not committed, ran it on the same Redis. Three runs of 3,000 reads each gave these means:

| Run | Two round trips | One round trip (Lua) |
| --- | --- | --- |
| 1 | 183 µs | 118 µs |
| 2 | 203 µs | 111 µs |
| 3 | 150 µs | 188 µs |

The gain is inside the run-to-run noise, and the justification for no change rests on the committed round-trip counts above. The change would also add script registration, `NOSCRIPT` recovery after a Redis restart or `SCRIPT FLUSH`, and a rule that moves into script text. The namespace key and the value key would no longer be separate commands, which Redis Cluster does not allow without hash tags. Caching the namespace in the process would save more, but another process could clear the cache and this process would keep serving the old entry. That breaks the freshness rule below, so it is not an option.

## Cost per query

Every cache operation pays one extra round trip. At the loopback figure, a request with N cache operations pays about N × 70 µs. On a longer link the cost grows in proportion to the round-trip time. The count N depends on the mode: `app/query.py` calls `cache_get` and `cache_set` for the query, vector and graph caches, and, per the issue, strict mode retrieves up to nine times in parallel (gap follow-ups add more). N × 70 µs is aggregate cache time, not added latency, because parallel calls overlap. The measurement here covers the cost per operation, not a full request. The full-request effect against model latency is not measured.

Revisit this if a deployment puts Redis on a slow link: measure `PING` from the backend host first. A mean above about 1 ms (a rule of thumb, not a measured threshold) makes the extra read worth another look.

## Freshness behavior that stays covered

`tests/test_redis_storage.py` runs against disposable Redis when `REDIS_TEST_URL` is set, and CI sets it. These tests were added with this measurement:

- Two clients: an entry set by one client expires for both, and `ttl=0` evicts it for both.
- A clear that fails during an outage is published when Redis returns. Neither client sees the old entry, and a later write is visible to both.
- A second generation tracker on the same Redis advances the corpus generation and clears the query cache while a request holds a cached answer, and again while a fresh answer is being written. The request returns `corpus_changed` in both cases. With the generation check in `_check_delivery_snapshot` disabled, both cases fail with `supported != corpus_changed`.
