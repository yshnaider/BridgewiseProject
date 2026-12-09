# StockPulse — Specification

An event-driven service that turns stock price ticks into per-ticker analysis.
It is a test target for a practice pytest suite, so correctness and observability matter more than features.

Stack: Python 3.12, FastAPI, pydantic v2, confluent-kafka, Couchbase Python SDK 4.x, redis-py, Docker Compose.

## Architecture

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 400}}}%%
flowchart LR
    client(["client / pytest<br/>(on the host)"])

    subgraph stack["docker compose"]
        api["<b>api</b><br/>FastAPI :8000"]
        worker["<b>worker</b><br/>consumer group:<br/>analyzer"]
        subgraph kafka["Kafka (KRaft, single broker)"]
            prices[["prices<br/>3 partitions"]]
            dlq[["prices.dlq<br/>1 partition"]]
        end
        redis[("<b>Redis</b><br/>cache only<br/>analysis:{TICKER}<br/>TTL 60 s")]
        cb[("<b>Couchbase</b><br/>bucket: stockpulse<br/>analysis::{TICKER}")]
    end

    client -- "POST /v1/prices<br/>GET /v1/analysis…" --> api
    api -- "publish, key = ticker<br/>acks=all, wait for ack" --> prices
    prices -- "consume one at a time,<br/>manual commit" --> worker
    worker -- "invalid message" --> dlq
    worker -- "insert / CAS replace" --> cb
    worker -- "DEL key after write" --> redis
    api -- "1. cache-first read" --> redis
    api -- "2. on miss: KV get<br/>list: SQL++ REQUEST_PLUS" --> cb
```

## Infrastructure (docker-compose.yml)

Pin exact image tags everywhere (no `latest`, no `7.x`).

### kafka
- `apache/kafka`, single broker, KRaft mode (no ZooKeeper).
- Listeners: `INTERNAL://kafka:9092` (containers), `EXTERNAL://localhost:9094` (host, where tests run), plus the controller listener.
- Auto-create topics OFF.
- One-off `kafka-init` container creates, with `--if-not-exists`:
  - `prices`: 3 partitions
  - `prices.dlq`: 1 partition

### couchbase
- Community edition 7.6, services: data, index, query.
- Ports 8091–8097 and 11210 mapped to the same numbers on the host.
- One-off `couchbase-init` container: cluster-init, bucket `stockpulse`, `setting-alternate-address --hostname localhost`, and a partial secondary index:
  `CREATE INDEX idx_analysis_score ON stockpulse(score DESC, ticker) WHERE META().id LIKE "analysis::%"`
- The node is named with an FQDN, `couchbase.stockpulse.internal` (Couchbase 7.6 rejects short names), made resolvable by a network alias.
- Containers connect with `couchbase://couchbase?network=default`; the host SDK connects with `couchbase://localhost?network=external`. The `network` parameter is required: without it the SDK picks the `localhost` alternate address inside containers too, and opening the bucket times out.
- `couchbase-init` depends on couchbase with `service_started` (NOT `service_healthy`), to avoid a startup deadlock.
- The couchbase healthcheck passes only when the bucket and index exist.
- `scripts/check_cb_host.py` proves host access: writes a document, reads it back, runs a REQUEST_PLUS query.

### redis
- `redis:7` (pinned), cache only.

### redpanda-console (optional tool)
- `redpandadata/console` (pinned), web UI on host port 8080: topics, messages, consumer group lag.
- Compose profile `tools`: started only by `make tools`, never by `make up`, so tests and `make mutation` never depend on it.

### startup
- Every long-running service has a healthcheck, so `docker compose up --wait` returns only when everything is ready.
- `api` and `worker` depend on `kafka-init` and `couchbase-init` with `service_completed_successfully`.
- `worker` uses `restart: unless-stopped`.

### config
All config from env vars, documented in `.env.example`:
`API_KEY`, `KAFKA_BOOTSTRAP`, `CB_URL`, `CB_USER`, `CB_PASS`, `REDIS_URL`, and the bug switches.

## API contract

All endpoints except `/health` require header `X-API-Key`.

| Endpoint | Request | Success | Errors |
| --- | --- | --- | --- |
| `POST /v1/prices` | `{ticker, price, ts}`; ticker = 1–10 letters or digits starting with a letter, uppercased by the API; price > 0; ts = epoch ms (int) | `202 {"event_id": "<uuid4>"}` | 401 missing/wrong key; 422 invalid body; 503 Kafka delivery failed |
| `GET /v1/analysis/{ticker}` | — | 200 analysis document, header `X-Cache: HIT` or `MISS` | 401; 404 unknown ticker |
| `GET /v1/analysis?min_score=&limit=` | min_score 0–10, limit 1–100 (default 20) | `200 {"items": [...], "count": n}`, sorted by score, highest first | 401; 422 out-of-range parameters |
| `GET /health` | — | `200 {"kafka":"ok","couchbase":"ok","redis":"ok"}` | 503 when any dependency is down |

### POST /v1/prices
- Publishes JSON `{event_id, ticker, price, ts}` to `prices` with key = ticker.
- Producer: `acks=all`, idempotence on.
- Returns 202 only after the delivery report confirms the message. Delivery failure or timeout → 503.

### GET /v1/analysis (list)
- SQL++ query with `scan_consistency = REQUEST_PLUS`, and the predicate `META().id LIKE "analysis::%"` so the partial index is used.

### Cache (GET /v1/analysis/{ticker})
- Read Redis key `analysis:{TICKER}` first → `X-Cache: HIT`.
- On a miss: read Couchbase, store the JSON with a 60-second TTL, return `X-Cache: MISS`.
- Known limitation (accepted): the cache-aside race — a slow miss can re-cache an old document right after the worker deleted the key; staleness is bounded by the TTL.

## Analysis document

Couchbase key `analysis::{TICKER}`:

```json
{
  "ticker": "AAPL",
  "window": [100.0, 101.5, 102.0, 101.0, 103.0],
  "last_price": 103.0,
  "last_ts": 1765000000000,
  "sma_5": 101.5,
  "change_pct": 3.0,
  "score": 6.5,
  "ticks_count": 5,
  "source_event_ids": ["<uuid>"],
  "summary": "AAPL is up 3.00% over the last 5 ticks. Score: 6.5/10.",
  "updated_at": "2026-12-05T10:00:00Z"
}
```

- `ticks_count`: total number of accepted ticks for this ticker; it keeps growing past 5.
- `source_event_ids`: every `event_id` ever accepted for this ticker, in order. It grows without limit. That is accepted for this project.
- `updated_at`: UTC time of the last write, ISO-8601 with a `Z` suffix, as in the example.

## Business rules (worker)

The rules are pure functions in `services/worker/analysis.py`.

1. `window` = the last 5 accepted prices, oldest first (fewer if there are fewer ticks).
2. `sma_5` = mean of the window, rounded to 2 decimals.
3. `change_pct` = (last − first in window) / first × 100, rounded to 2 decimals; 0 for a single tick.
4. `score` = clamp(5 + change_pct / 2, 0, 10), rounded to 1 decimal.
5. Duplicate: an `event_id` already in `source_event_ids` is ignored.
6. Stale: a tick with `ts` STRICTLY older than `last_ts` is ignored. An equal `ts` is accepted.
7. Invalid message (not JSON, missing field, wrong type such as `"price": "abc"`, price ≤ 0, `event_id` not a UUID, ticker not matching the API rule of 1–10 letters or digits starting with a letter): publish `{"error": "<reason>", "original": "<raw message string>"}` to `prices.dlq`.
8. `summary` = `"{TICKER} is up|down|flat {abs(change_pct):.2f}% over the last {n} ticks. Score: {score}/10."`, where `n` = `len(window)` (at most 5).

## Worker processing

- Consumer group `analyzer`, `enable.auto.commit = false`, one message at a time (order within a partition is kept).
- State lives in the `analysis::{T}` document itself (window + event ids); no extra state store.
- Per message:
  1. Parse and validate. Invalid → DLQ send, `flush`, commit only if nothing is still pending.
  2. Read the current document. Duplicate or stale → commit without a write.
  3. Write: `insert` for a new document, `replace` with CAS for an update.
  4. `DEL` Redis key `analysis:{TICKER}`. If Redis fails: log a WARNING and continue.
  5. Commit the offset synchronously (`asynchronous=False`).
- Couchbase write failure: retry 5 times with backoff, then exit non-zero (Docker restarts it; the uncommitted message is redelivered). Never block longer than `max.poll.interval.ms`.

## Bug switches

Env vars, default `0`. Compose passes them as `BUG_X: ${BUG_X:-0}`. Each service logs a WARNING at startup for every switch that is on.

| Switch | Service | Bug |
| --- | --- | --- |
| `BUG_NO_DEDUP` | worker | Skips the `event_id` check |
| `BUG_ACCEPT_STALE` | worker | Processes ticks older than `last_ts` |
| `BUG_WINDOW_6` | worker | Keeps 6 prices in the window |
| `BUG_NO_CLAMP` | worker | Score not clamped to 0–10 |
| `BUG_SUMMARY_SIGN` | worker | Summary says "up" for a drop |
| `BUG_SWALLOW_INVALID` | worker | Drops invalid messages instead of sending them to the DLQ |
| `BUG_NO_CACHE_INVALIDATION` | worker | Never deletes the Redis key |
| `BUG_CACHE_NO_TTL` | api | Caches without an expiry |
| `BUG_LIST_NO_AUTH` | api | List endpoint skips the key check |

## Deliverables

- `services/api/`, `services/worker/` (each with a Dockerfile)
- `docker-compose.yml`, `.env.example`
- `scripts/smoke.sh`: curl check that POST → worker → GET works end to end
- `scripts/check_cb_host.py`
- `Makefile` targets: `up` (`compose up --wait`), `down` (`compose down -v`), `logs`, `smoke`, `mutation`, `tools` (Redpanda Console)
- `make mutation`:
  1. Run pytest with no switches. It must pass, otherwise stop: the report would mean nothing.
  2. For each switch: `BUG_X=1 docker compose up -d --wait --force-recreate <service>`, run pytest, record red/green, recreate the service clean.
  3. Print a table. Pytest exit code 5 ("no tests collected") is reported as "no tests", not red.
- `README.md`: how to run, architecture, contracts, bug switches
- `tests/`: the pytest suite. Claude builds the framework (clients, fixtures, factories, models, waits, reporting); the test cases and the oracle are written by hand. CLAUDE.md lists who owns which file.
