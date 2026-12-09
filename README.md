# StockPulse

An event-driven service that turns stock price ticks into per-ticker analysis.
It is a **test target**: a small but realistic system for practising test
automation against HTTP, Kafka, Couchbase and Redis. It has built-in *bug
switches* that break single rules, so you can check that your test suite
catches each one.

Stack: Python 3.12, FastAPI, pydantic v2, confluent-kafka, Couchbase Python SDK 4.x,
redis-py, Docker Compose.

> **Build status:** complete. Infrastructure, the API, the worker, all nine bug
> switches, `make smoke` and `make mutation`.

---

## Contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Addresses: containers vs. host](#addresses-containers-vs-host)
- [Configuration](#configuration)
- [API contract](#api-contract)
- [Kafka messages](#kafka-messages)
- [Analysis document](#analysis-document)
- [Worker rules](#worker-rules)
- [Bug switches](#bug-switches)
- [CI: GitHub Actions and Pages](#ci-github-actions-and-pages)
- [Notes for writing tests](#notes-for-writing-tests)
- [Windows notes](#windows-notes)
- [Project layout](#project-layout)
- [Troubleshooting](#troubleshooting)

---

## Quick start

Prerequisites:
- Docker Desktop with at least 4 GB of memory
- GNU make and bash (on Windows: Git Bash, plus `scoop install make`)
- Python 3.12 or newer for the host-side tools
- Optional, for HTML test reports: the Allure CLI and Java 8+ (`scoop install allure`)

```bash
make up          # build, start, and return only when every service is healthy
make venv        # host virtualenv (.venv) with the SDKs and pytest
make check-host  # prove the host can reach Couchbase, Kafka and Redis
```

`make up` copies `.env.example` to `.env` if there is no `.env` yet.

Try it:

```bash
curl -s localhost:8000/health
# {"kafka":"ok","couchbase":"ok","redis":"ok"}

curl -s -X POST localhost:8000/v1/prices \
  -H 'X-API-Key: dev-secret-key' -H 'Content-Type: application/json' \
  -d '{"ticker":"aapl","price":187.5,"ts":1764950400000}'
# {"event_id":"89e76938-af54-4e08-9c26-b5260bb316d4"}

curl -s -i localhost:8000/v1/analysis/AAPL -H 'X-API-Key: dev-secret-key'
```

Stop everything and delete all data with `make down`.

| Target | What it does |
|---|---|
| `make up` | `docker compose up -d --build --wait` |
| `make down` | `docker compose down -v`: stops everything and **deletes all data** |
| `make logs` | Follow the logs of all services |
| `make ps` | Show the status of all containers, including the one-shot init containers |
| `make venv` | Create `.venv` and install `requirements-dev.txt` |
| `make check-host` | Run `scripts/check_cb_host.py` |
| `make tools` | Start the optional [Redpanda Console](#redpanda-console) on <http://localhost:8080> |
| `make smoke` | Run `scripts/smoke.sh`: POST → worker → GET, end to end, then delete its data |
| `make mutation` | Turn on each bug switch in turn, run pytest, and report which switches made it fail ([details](#make-mutation)) |
| `make mutation-gaps` | `make mutation` with 3 seeds per switch, then Claude Code explains each switch not caught in every run, with test ideas ([details](#make-mutation-gaps-the-mutation-gap-hunter)) |
| `make report` | Run the suite with `pytest -n 4`, then `make allure`. Exits with pytest's exit code |
| `make allure` | Build `reports/allure-report/index.html`, one self-contained file you open in a browser, from the latest run. Every pytest run writes Allure results to `reports/allure-results` (set in `pytest.ini`); VS Code runs write `reports/vscode-allure-results` instead. Each test shows its docstring as the description, and one step per action it took (API requests and responses, Kafka sends, DLQ reads, Couchbase and Redis reads, waits), with the bodies attached; the same actions are in its `log` attachment. The Environment panel shows the addresses, the bug switches the running api and worker logged as on, the random seed and the xdist workers |

---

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

GitHub renders this diagram. In VS Code, install a Mermaid preview extension
(for example *Markdown Preview Mermaid Support*).

| Service | Image | Host ports | Role |
|---|---|---|---|
| `api` | built from `services/api` | 8000 | Accepts ticks, publishes them to Kafka, serves analysis |
| `worker` | built from `services/worker` | none | Consumes `prices`, computes the analysis, writes it to Couchbase, invalidates the cache, sends bad messages to `prices.dlq` |
| `kafka` | `apache/kafka:4.3.2` | 9094 | Single broker in KRaft mode. Auto-create topics is **off**. |
| `kafka-init` | built from `infra/kafka` | none | One-shot: creates `prices` (3 partitions) and `prices.dlq` (1) |
| `couchbase` | `couchbase:community-7.6.2` | 8091–8097, 11210 | Stores analysis documents |
| `couchbase-init` | built from `infra/couchbase` | none | One-shot: cluster, bucket `stockpulse`, alternate address, index |
| `redis` | `redis:7.4.12` | 6380 | Cache only (persistence off) |
| `redpanda-console` | `redpandadata/console:v3.15.0` | 8080 | Optional Kafka web UI, profile `tools` (`make tools`) |

### Startup order and health

`docker compose up --wait` returns only when everything is ready. The healthchecks
make sure "running" really means "usable":

- `kafka` is healthy only when both topics exist.
- `couchbase` is healthy only when the list-query index `idx_analysis_score` is online.
- `api` is healthy only when its own `/health` returns 200.
- Each init container depends on its server with `service_started`, **not**
  `service_healthy`. The server only becomes healthy after its init container
  has run, so requiring "healthy" would deadlock.
- `api` (and later `worker`) depends on both init containers with
  `service_completed_successfully`.

Both init scripts are idempotent, so running `make up` on a stack that is
already running is safe.

The init scripts are copied into small images rather than mounted with a bind
mount. This works even when Docker Desktop is not allowed to share the project
folder.

---

## Addresses: containers vs. host

Tests run **on the host**, so they use the host-side addresses.

| Dependency | From containers | From the host (tests) |
|---|---|---|
| API | `http://api:8000` | `http://localhost:8000` |
| Kafka | `kafka:9092` | `localhost:9094` |
| Couchbase | `couchbase://couchbase?network=default` | `couchbase://localhost?network=external` |
| Redis | `redis://redis:6379/0` | `redis://localhost:6380/0` |
| Couchbase web UI | none | <http://localhost:8091> (`Administrator` / `password`) |
| Redpanda Console | none | <http://localhost:8080> (after `make tools`) |

**Kafka** has two listeners:
- `INTERNAL://kafka:9092`, which the containers use;
- `EXTERNAL://localhost:9094`, which is advertised to the host.

**Couchbase** gives out node addresses in its cluster map, so the host can only
connect if the cluster also publishes addresses that work from the host:
- The node is named `couchbase.stockpulse.internal`. Couchbase 7.6 rejects short
  names like `couchbase`, so a network alias makes that full name resolvable
  inside Docker.
- `couchbase-init` sets an **alternate address** `localhost` with the same port
  numbers. The ports are published 1:1.
- The `network=` parameter in the connection string selects which addresses
  the SDK uses: `default` for the internal ones, `external` for the alternate
  ones. Always set it. Without it, the SDK's auto-detection picks the external
  addresses from inside containers too, and opening the bucket times out.

`make check-host` proves the host path works. It prints the endpoints the SDK
actually connects to, writes and reads a document, and runs a REQUEST_PLUS
query.

### Redpanda Console

An optional Kafka web UI. It is useful for watching the system while you write tests:
- browse messages in `prices` and `prices.dlq`, with keys and partitions;
- see consumer group `analyzer`: committed offsets and lag per partition.

```bash
make tools        # docker compose --profile tools up -d --wait redpanda-console
# open http://localhost:8080
```

It runs in the Compose profile `tools`, so `make up`, the tests and
`make mutation` never start or depend on it. `make down` removes it too.

---

## Configuration

All configuration comes from environment variables. Compose reads them from
`.env`; see `.env.example`. Every variable has a default in
`docker-compose.yml`, so the stack also starts without a `.env` file.

| Variable | Default | Used by |
|---|---|---|
| `API_KEY` | `dev-secret-key` | api |
| `KAFKA_BOOTSTRAP` | `kafka:9092` | api, worker |
| `CB_URL` | `couchbase://couchbase?network=default` | api, worker |
| `CB_USER` / `CB_PASS` | `Administrator` / `password` | api, worker, couchbase-init |
| `REDIS_URL` | `redis://redis:6379/0` | api, worker |
| `BUG_*` | `0` | See [Bug switches](#bug-switches) |

These values are for the **containers**. `scripts/check_cb_host.py` uses
separate variables with host defaults (`HOST_CB_URL`, `HOST_KAFKA_BOOTSTRAP`,
`HOST_REDIS_URL`), so the two sets never clash.

---

## API contract

Every endpoint except `/health` requires the header `X-API-Key`.

**Authentication runs first.** A request with a missing or wrong key gets
`401 {"detail": "missing or invalid X-API-Key"}`, even if its body is also
invalid or is not JSON at all.

Interactive docs (Swagger UI) are at <http://localhost:8000/docs>. To use
"Try it out" on the `/v1/...` endpoints, click **Authorize**, enter the
`API_KEY` value from `.env`, and click **Authorize** again. The key is kept across
page reloads; **Logout** in the same dialog removes it.

### `POST /v1/prices`

Body:

```json
{"ticker": "aapl", "price": 187.5, "ts": 1764950400000}
```

| Field | Rule |
|---|---|
| `ticker` | String, 1–10 letters or digits, starting with a letter (`^[A-Za-z][A-Za-z0-9]{0,9}$`). Uppercased by the API. |
| `price` | JSON number, `> 0`. **Strict**: the string `"100"`, `true`, NaN and Infinity are rejected. Integers are accepted. |
| `ts` | Epoch milliseconds, JSON integer. **Strict**: `"123"`, `1.5` and `true` are rejected. |

Unknown extra fields are ignored.

| Status | When | Body |
|---|---|---|
| 202 | The broker acknowledged the message | `{"event_id": "<uuid4>"}` |
| 401 | Missing or wrong `X-API-Key` | `{"detail": "..."}` |
| 422 | Invalid body (including malformed JSON) | FastAPI validation errors: `{"detail": [{"type": ..., "loc": ["body", "price"], ...}]}` |
| 503 | Kafka did not confirm delivery | `{"detail": "could not publish the tick to Kafka"}` |

The API publishes `{event_id, ticker, price, ts}` to `prices`, with
key = ticker. **202 means the message is durably in Kafka.** The producer is
idempotent with `acks=all`, and the request waits for the delivery report. If
delivery fails or times out (5 s), the response is 503. `price` is always
published as a float, so `410` becomes `410.0`.

### `GET /v1/analysis/{ticker}`

The ticker is uppercased, so `aapl` and `AAPL` are the same.

| Status | Body | `X-Cache` |
|---|---|---|
| 200 | The [analysis document](#analysis-document) | `HIT` (from Redis) or `MISS` (from Couchbase) |
| 404 | `{"detail": "no analysis for ticker XYZ"}` | `MISS` |
| 401 | Missing or wrong key | none |
| 503 | Couchbase error | none |

Cache flow:
1. Read the Redis key `analysis:{TICKER}`. If it exists, return it as a **HIT**.
2. Otherwise read the Couchbase document `analysis::{TICKER}`.
3. Store the JSON in Redis with a **60-second TTL** and return it as a **MISS**.

A HIT returns exactly the bytes stored on the MISS. If Redis is down, the
endpoint still answers from Couchbase (as a MISS) and logs a WARNING.

### `GET /v1/analysis?min_score=&limit=`

| Parameter | Type | Range | Default |
|---|---|---|---|
| `min_score` | number | 0–10 | 0 |
| `limit` | integer | 1–100 | 20 |

Any value outside these ranges, or not a number, gives 422.

The response is `{"items": [<analysis document>, ...], "count": n}`, where
`count` is the number of items returned.

The results come from a SQL++ query with `scan_consistency = REQUEST_PLUS`, so
documents written just before the request are included:

```sql
SELECT s.* FROM `stockpulse` s
WHERE META(s).id LIKE 'analysis::%' AND s.score >= $min_score
ORDER BY s.score DESC, s.ticker ASC
LIMIT $limit
```

Items are sorted by score, highest first, then by ticker A→Z when scores are
equal. The query uses the index
`idx_analysis_score ON stockpulse(score DESC, ticker) WHERE META().id LIKE 'analysis::%'`.

> The query service writes whole-number floats as integers: a stored score
> `5.0` comes back as `5` here, but as `5.0` from `GET /v1/analysis/{ticker}`.
> The numbers are equal, but the JSON text is not.

### `GET /health`

No authentication.

- `200 {"kafka":"ok","couchbase":"ok","redis":"ok"}`
- `503` with the same keys, where any failing dependency shows `"error"`.
  Example: `{"kafka":"ok","couchbase":"ok","redis":"error"}`.

What each check does (2 s timeout each):
- Kafka: a metadata request for `prices`.
- Couchbase: a KV `exists` and `SELECT 1`.
- Redis: `PING`.

---

## Kafka messages

| Topic | Partitions | Key | Value |
|---|---|---|---|
| `prices` | 3 | ticker | `{"event_id": "<uuid4>", "ticker": "AAPL", "price": 187.5, "ts": 1764950400000}` |
| `prices.dlq` | 1 | none | `{"error": "<reason>", "original": "<raw message as a string>"}` |

All messages for one ticker share a key, so they go to the same partition and
stay in order.

---

## Analysis document

Couchbase key: `analysis::{TICKER}` in bucket `stockpulse` (default collection).
Redis cache key: `analysis:{TICKER}`.

```json
{
  "ticker": "AAPL",
  "window": [100.0, 104.0, 103.0],
  "last_price": 103.0,
  "last_ts": 1764950400002,
  "sma_5": 102.33,
  "change_pct": 3.0,
  "score": 6.5,
  "ticks_count": 3,
  "source_event_ids": ["…", "…", "…"],
  "summary": "AAPL is up 3.00% over the last 3 ticks. Score: 6.5/10.",
  "updated_at": "2026-12-05T18:20:00Z"
}
```

| Field | Meaning |
|---|---|
| `window` | The last 5 accepted prices, oldest first (fewer if fewer ticks have been accepted) |
| `last_price`, `last_ts` | Price and `ts` of the newest accepted tick |
| `sma_5` | Mean of `window`, 2 decimals |
| `change_pct` | `(last - first) / first * 100` over `window`, 2 decimals; `0.0` for a single tick |
| `score` | `clamp(5 + change_pct / 2, 0, 10)`, 1 decimal |
| `ticks_count` | Total number of accepted ticks for this ticker (keeps growing past 5) |
| `source_event_ids` | Every `event_id` ever accepted for this ticker, in order |
| `summary` | `"{TICKER} is up\|down\|flat {abs(change_pct):.2f}% over the last {n} ticks. Score: {score}/10."` |
| `updated_at` | UTC time of the last write, ISO-8601 with a `Z` suffix |

---

## Worker rules

The worker reads topic `prices` in consumer group `analyzer`, one message at
a time. The rules are pure functions in
[services/worker/analysis.py](services/worker/analysis.py); the Kafka,
Couchbase and Redis handling is in [services/worker/main.py](services/worker/main.py).

1. `window` = the last 5 accepted prices, oldest first (fewer if fewer ticks).
2. `sma_5` = mean of the window, rounded to 2 decimals.
3. `change_pct` = (last − first in window) / first × 100, rounded to 2 decimals; 0 for a single tick.
4. `score` = clamp(5 + `change_pct` / 2, 0, 10), rounded to 1 decimal. It is computed from the **rounded** `change_pct`.
5. A duplicate `event_id` (already in `source_event_ids`) is ignored.
6. A tick with `ts` **strictly older** than `last_ts` is ignored. An equal `ts` is accepted.
7. Invalid message → publish `{"error": "<reason>", "original": "<raw message>"}`
   to `prices.dlq`, then continue. See [DLQ reasons](#dlq-reasons).
8. `enable.auto.commit = false`. The offset is committed only after the
   Couchbase write succeeds (at-least-once delivery).
9. After every write, delete the Redis key `analysis:{TICKER}`.
10. `summary` = `"{TICKER} is up|down|flat {abs(change_pct):.2f}% over the last {n} ticks. Score: {score}/10."`

Implementation choices:

- **Rounding is half-up**, the way you would do it by hand: `0.125 → 0.13`
  and `3.75 → 3.8`. All arithmetic is done in `Decimal` on the prices' decimal
  text, so float noise never changes a rounded result. Python's `round()` would
  give `0.12`.
- The direction word is `up` if `change_pct > 0`, `down` if `< 0`, and `flat` if `== 0`.
  It uses the **rounded** `change_pct`, so a change of -0.001% reads `flat 0.00%`.
- `{score}` in the summary is printed as a float: `6.5`, `0.0`, `10.0`.
- `n` is `len(window)`, the number of ticks `change_pct` covers, so it is at
  most 5. A single tick reads `"... over the last 1 ticks ..."`; the text comes
  straight from the template.
- The worker also uppercases `ticker`, in case a message is published straight to Kafka.
- **Writes:** `insert` for a new document, `replace` with CAS for an update. On
  a CAS conflict the worker reads the document again and recomputes.
- **Couchbase write failure:** retry 5 times with backoff, then exit non-zero.
  Compose restarts the worker (`restart: unless-stopped`), and the uncommitted
  message is delivered again. No single wait exceeds `max.poll.interval.ms`.
- **Commits are synchronous.** Duplicate and stale messages are committed
  without a write.
- **Invalid messages:** the worker flushes the DLQ producer, and commits only if
  no DLQ message is still pending.
- **Redis `DEL` failure:** logged as a WARNING, and the offset is still
  committed. The 60 s TTL limits how long the cache can be stale.
- **A new consumer group starts at the oldest message** (`auto.offset.reset = earliest`),
  so ticks posted before the worker's first start are processed too.
- **Timeouts:** `max.poll.interval.ms = 60000`. The worst case between two
  polls is about 31 s (6 Couchbase attempts plus 15.5 s of backoff) or a 10 s
  DLQ flush. `session.timeout.ms = 10000`, so a crashed worker leaves the group
  quickly.
- **Healthcheck:** the worker touches `/tmp/worker-alive` after every poll while
  it holds partitions. It is healthy only while that file is fresh, so
  `make up` returns only once the worker is actually consuming.

### Worker log

The worker logs one line per message, so a failing test can be explained from
`docker compose logs worker`:

```
outcome=accepted  ticker=AAPL event_id=… partition=2 offset=5 price=90.0 window=[104.0, 103.0, 110.0, 120.0, 90.0] score=0.0
outcome=duplicate ticker=AAPL event_id=… ts=1796500000020 partition=2 offset=7
outcome=stale     ticker=AAPL event_id=… ts=1796500000020 partition=2 offset=9
outcome=dlq       reason='invalid price: must be > 0' partition=2 offset=16
```

Failures appear as `WARNING ... failed (retry n/5 in …s)`,
`WARNING redis DEL ... failed`, and `CRITICAL stopping with exit code 1: …`.

### DLQ reasons

The worker checks these in order and reports the first one that fails.
Extra fields are ignored. The DLQ message has no key.

| `error` | When |
|---|---|
| `empty message` | The message has no value |
| `not JSON` | The value is not UTF-8 JSON |
| `not a JSON object` | Valid JSON, but not an object (e.g. a list) |
| `missing field: <name>` | `event_id`, `ticker`, `price` or `ts` is absent |
| `wrong type: event_id must be a string` | |
| `invalid event_id: not a UUID` | Not in the form `8-4-4-4-12` hex digits (any case). It is compared exactly as given. |
| `wrong type: ticker must be a string` | |
| `invalid ticker: must be 1-10 letters or digits, starting with a letter` | Same rule as the API, e.g. `BRK-B` or `""` |
| `wrong type: price must be a number` | e.g. `"abc"`, `"100"`, `true`, `null` |
| `invalid price: must be > 0` | `0`, negative, `NaN` or `Infinity` |
| `wrong type: ts must be an integer` | e.g. `"x"`, `1.5`, `true` |
| `invalid price: analysis out of range` | The results do not fit in a float (e.g. a jump from 1e-300 to 1e300) |

Worked example: ticks for `AAPL` at 100, 104, 103, 110, 120, 90, with increasing `ts`.

| After tick | window | sma_5 | change_pct | score | ticks_count | summary |
|---|---|---|---|---|---|---|
| 100 | [100] | 100.0 | 0.0 | 5.0 | 1 | `AAPL is flat 0.00% over the last 1 ticks. Score: 5.0/10.` |
| 103 | [100, 104, 103] | 102.33 | 3.0 | 6.5 | 3 | `AAPL is up 3.00% over the last 3 ticks. Score: 6.5/10.` |
| 90 | [104, 103, 110, 120, 90] | 105.4 | -13.46 | 0.0 (clamped from -1.73) | 6 | `AAPL is down 13.46% over the last 5 ticks. Score: 0.0/10.` |

---

## Bug switches

Each switch breaks exactly one rule. All are off by default. Set a switch to
`1` to turn it on. The service logs `WARNING ... BUG SWITCH ON: <name>` at
startup for every switch that is on.

| Switch | Service | Effect when on |
|---|---|---|
| `BUG_NO_DEDUP` | worker | A duplicate `event_id` is processed again (rule 5) |
| `BUG_ACCEPT_STALE` | worker | Ticks older than `last_ts` are accepted (rule 6) |
| `BUG_WINDOW_6` | worker | The window keeps 6 prices instead of 5 (rules 1–3) |
| `BUG_NO_CLAMP` | worker | `score` is not clamped to 0–10 (rule 4) |
| `BUG_SUMMARY_SIGN` | worker | `summary` says `up` for a drop (rule 10) |
| `BUG_SWALLOW_INVALID` | worker | Invalid messages are dropped instead of sent to `prices.dlq` (rule 7) |
| `BUG_NO_CACHE_INVALIDATION` | worker | The worker does not delete `analysis:{TICKER}` after a write (rule 9) |
| `BUG_CACHE_NO_TTL` | api | Cache entries are stored without a TTL |
| `BUG_LIST_NO_AUTH` | api | `GET /v1/analysis` works without `X-API-Key` |

To turn one on by hand, recreate only the affected service:

```bash
BUG_LIST_NO_AUTH=1 docker compose up -d --wait --force-recreate api
docker compose logs api | grep "BUG SWITCH"
docker compose up -d --wait --force-recreate api      # back to normal
```

### `make mutation`

Automates the above (`scripts/mutation.sh`):
1. Recreate `api` and `worker` with every switch off and run pytest. This run must
   pass, or the script stops: the report would mean nothing.
2. For each switch: recreate its service with only that switch on, check from the
   service's startup log that exactly that switch is on, run pytest, record the
   result, and recreate the service clean.
3. Print a table:

```
SWITCH                      SERVICE RESULT          EXIT  PYTEST
BUG_NO_DEDUP                worker  red (caught)    1     1 failed, 41 passed in 1.96s
BUG_WINDOW_6                worker  green (missed)  0     42 passed in 1.97s
...
```

- **red (caught):** pytest failed with the switch on. That is what you want.
- **green (missed):** the suite passed although a rule was broken: a test is missing.
- **no tests:** pytest exit code 5 (nothing collected).
- Any other non-zero exit code counts as red. The `EXIT` column shows it: `1` means
  tests failed; `3` means the health gate in `tests/conftest.py` stopped the run.

- **flaky catch k/N** (with `MUTATION_REPEATS=N`): caught in only k of N runs. The suite
  caught the bug by luck of the random data or test order; a deterministic test is missing.

`MUTATION_REPEATS=N make mutation` runs pytest N times per step, each with its own random
seed (default 1). The baseline must pass all N runs.

Everything goes to `reports/mutation/`, emptied at the start of every run:
- `switches.tsv`: one row per switch, with its result and how many runs caught it;
- `runs.tsv`: one row per pytest run, with its seed, exit code and failed tests;
- `logs/<label>.log`: the full pytest output of each run;
- `<label>.html`: an Allure report per run, built from `results/<label>/` (without the Allure
  CLI only the raw results are written).

A label is `baseline` or the switch name, plus `-run<k>` for runs after the first.
`PYTEST_ARGS` changes the pytest options (default `-q -n 4`). On exit, even after
Ctrl+C, the script recreates `api` and `worker` with every switch off. A run takes
about 5 minutes, mostly container restarts.

A switch set to `1` in `.env` would be on in every "clean" run, so the script
stops if a clean service logs any `BUG SWITCH ON`.

### `make mutation-gaps`: the mutation gap hunter

`scripts/mutation_gaps.sh` runs the mutation check with 3 seeds per switch
(`MUTATION_REPEATS`), then has Claude Code analyse every switch that is not caught in all
runs. The instructions are in `scripts/mutation_gaps_prompt.md`. For each such switch,
`reports/mutation/gaps.md` gives:
- the bug, with `file:line`;
- the SPEC rule it breaks;
- why the suite misses it, or for a flaky catch, which random property decided it;
- a deterministic test idea in plain words: scenario, values, and the expected result
  with its arithmetic.

Claude only gets read-only tools (`Read`, `Grep`, `Glob`): it never writes tests or changes
files. If every switch is caught in every run, Claude is not called.

- **Local use:** needs the `claude` CLI (`npm install -g @anthropic-ai/claude-code`), signed in.
- **Settings:** `GAPS_MODEL` (default `claude-opus-5-5`) and `GAPS_BUDGET_USD` (default 5, the
  most one analysis may spend).
- **In CI:** see the next section.

---

## CI: GitHub Actions and Pages

`.github/workflows/tests.yml` runs on every push to `main`, on pull requests, and by
hand (Actions -> Tests -> Run workflow). On an `ubuntu-24.04` runner it:

1. starts the stack with `make up` (`.env` comes from `.env.example`);
2. runs `pytest -n 4` and builds the Allure report;
3. uploads the report, the raw results, `pytest.log` and all service logs
   (`compose.log`) as the run's artifact `test-report-<run number>`;
4. on `main` only: publishes the report to GitHub Pages,
   https://yshnaider.github.io/BridgewiseProject/, with the trend graphs of earlier runs.

The report is published even when tests fail; the run is still marked failed.
Pull requests never publish: download their report from the run's artifacts.

One-time setup: **Settings -> Pages -> Build and deployment -> Source: GitHub Actions**.

`.github/workflows/mutation.yml` runs `scripts/mutation_gaps.sh`:
- **When:** on pushes to `main` that change `services/`, `tests/`, the mutation scripts or the
  compose file; or by hand (Actions -> Mutation gaps -> Run workflow, where you can set the
  number of runs per switch).
- **Output:** the run's summary page shows the mutation table and the gap analysis.
  The artifact `mutation-report-<run number>` has `gaps.md`, `runs.tsv`, the logs and the
  Allure reports.
- **Status:** gaps show as a warning, not a failure. The run fails only if the mutation
  check itself fails, e.g. a red baseline.
- **One-time setup:** add one repository secret (Settings -> Secrets and variables -> Actions):
  - `CLAUDE_CODE_OAUTH_TOKEN`: run `claude setup-token` and paste the token. It uses your
    Claude subscription (Pro or Max), so there is no extra cost, but it shares your usage limits.
  - or `ANTHROPIC_API_KEY`: a Claude API key from console.anthropic.com, billed per use.

  Set only one. Without either, the mutation check still runs, and only the analysis is
  skipped.

---

## Notes for writing tests

- **Use host addresses:** `http://localhost:8000`, `localhost:9094`,
  `couchbase://localhost?network=external` and `redis://localhost:6380/0`.
- **Data persists until `make down`.** Give each test its own ticker, for
  example `"T" + uuid.uuid4().hex[:9].upper()`. That is 10 characters, starts
  with a letter, and is alphanumeric.
- **The worker is asynchronous.** After a POST, poll
  `GET /v1/analysis/{ticker}` (or Couchbase) until the expected state appears,
  with a timeout. Don't use a fixed sleep.
- **To send invalid messages,** produce straight to `prices` on
  `localhost:9094`; the API never publishes invalid data. Read `prices.dlq`
  with your own consumer group.
- **Cache entries live 60 s.** A HIT right after a worker write means the
  invalidation failed.

---

## Windows notes

- Run `make` from **Git Bash**, using the scoop build (`scoop install make`).
  The MSYS2 `make` (`C:\msys64\usr\bin\make.exe`) loses the environment when
  started from Git Bash, so `docker compose` is not found. From PowerShell it
  works.
- Git Bash rewrites Linux paths in arguments, so
  `docker compose exec kafka /opt/kafka/bin/...` fails. Prefix such commands
  with `MSYS_NO_PATHCONV=1`.
- Redis is published on host port **6380** because 6379 is often already taken
  by a local Redis (for example one running in WSL).
- Shell scripts are pinned to LF line endings in `.gitattributes`. A CRLF
  script fails inside the Linux containers.

---

## Project layout

```
docker-compose.yml          all services, healthchecks, startup order
.env.example                container configuration + BASE_URL for tests (copied to .env by make up)
.github/workflows/tests.yml CI: stack up, pytest, Allure report to GitHub Pages
.github/workflows/mutation.yml CI: mutation gap hunter
Makefile                    up / down / logs / ps / venv / check-host / tools / smoke / mutation / mutation-gaps / report / allure
requirements-dev.txt        host-side packages: SDKs + pytest (xdist, randomly, allure-pytest)
pytest.ini                  testpaths, Allure results folder, INFO log capture for the report
reports/                    allure-results/, allure-report/index.html, vscode-allure-results/, mutation/ (git-ignored)
infra/
  kafka/                    kafka-init image: create-topics.sh
  couchbase/                couchbase-init image: init.sh (cluster, bucket, alternate address, index)
services/
  api/                      FastAPI app: app/main.py, clients.py, models.py, config.py
  worker/                   analysis.py (pure rules), main.py (consume loop), config.py
scripts/
  check_cb_host.py          proves host access to Couchbase, Kafka and Redis
  smoke.sh                  end-to-end curl check (make smoke)
  mutation.sh               one pytest run per bug switch (make mutation)
  mutation_gaps.sh          mutation check + Claude gap analysis (make mutation-gaps)
  mutation_gaps_prompt.md   the gap hunter's instructions
tests/                      your pytest suite (a package: import as tests.<module>)
  conftest.py               session clients, health gate, per-test ticker + cleanup, Allure Environment panel
  config.py                 settings from env vars (pydantic-settings)
  clients/                  api_client, kafka_client, couchbase_repo, redis_client
  models.py                 pydantic models of API responses
  oracle.py                 expected sma_5, change_pct, score, summary
  wait.py                   wait_until(fn, timeout, msg)
  report.py                 action(): a log line + an Allure step for each client call
  contract/ pipeline/ kafka/ cache/   test modules by area
```

---

## Troubleshooting

| Symptom | Check |
|---|---|
| `make up` reports `couchbase ... is unhealthy` | `docker compose logs couchbase-init`. Also check that Docker has at least 4 GB of memory. |
| `make up` reports `kafka ... is unhealthy` | `docker compose logs kafka-init` |
| `api` keeps restarting | `docker compose logs api`, usually a dependency or the `CB_URL` network setting |
| Port already in use | Another process holds 8000, 8091–8097, 9094, 11210 or 6380. Stop it, or change the host port in `docker-compose.yml`. |
| Start over from a clean state | `make down && make up` |
