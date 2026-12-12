# tests

The pytest suite for StockPulse. It runs on the host against the stack that `make up` starts, and sees the system only from outside: the HTTP API, plus direct access to Kafka, Couchbase and Redis.

Two layers live here:

- **The framework** (clients, fixtures, factories, models, waits, reporting) is built and maintained by Claude.
- **The test cases** (`test_*.py`) and **the oracle** (`oracle.py`) are written by hand.

[CLAUDE.md](../CLAUDE.md#test-framework) lists who owns which file, and the rules the framework follows.

## Running

```bash
make up          # start the stack; returns when every service is healthy
make venv        # once: host virtualenv with requirements-dev.txt
pytest           # the whole suite
pytest -n 4      # in parallel (pytest-xdist); the suite must pass this way
pytest -m kafka                           # one group: contract, kafka, cache, pipeline
pytest -m "cache or contract"             # several groups; -m "not kafka" skips one
pytest tests/cache -k ttl                 # a subset by folder and test name
pytest -m smoke                           # levels: smoke, sanity, regression (= all)
pytest -m "sanity and cache"              # levels and groups combine
make test M=kafka ARGS="-n 4"             # the same through make
pytest --randomly-seed=<seed>             # replay a run's order and random data
pytest -p no:randomly                     # fixed order, for debugging
make report      # pytest -n 4, then the Allure report: reports/allure-report/index.html
make mutation    # the suite once per bug switch: which bugs does it catch?
```

- **Groups:** every test is marked with its folder name under `tests/`, so the folders are the groups: `tests/kafka/` is `-m kafka`. A new folder becomes a group on its own; add it to `markers` in `pytest.ini` to give it a description (`pytest --markers` lists them). Allure shows the group as a tag.
- **Levels:** `smoke` (a handful of tests that prove the stack works), `sanity` (smoke plus one happy path per area), `regression` (every test). You tag tests with `@pytest.mark.smoke` or `@pytest.mark.sanity`; conftest adds `sanity` to smoke tests and `regression` to all, so the levels stay nested. To tag one case of a parametrized test: `pytest.param(..., marks=pytest.mark.smoke)`. Not the same as `make smoke`, which is the curl script.
- **Seeds:** pytest-randomly shuffles test order and reseeds `random` before each test. The seed is printed at the top of every run and shown in the Allure Environment panel.
- **Health gate:** if `GET /health` is not 200 at the start, the session stops with exit code 3 and tells you to run `make up`.
- **Data:** the stack keeps its data until `make down`. Each test uses its own ticker and cleans up after itself, so you never need to reset between runs.

## Configuration

`config.py` reads the settings with pydantic-settings, from the project's `.env` (created from `.env.example` by `make up`). Real environment variables win over `.env`.

| Setting | Default | What it is |
| --- | --- | --- |
| `BASE_URL` | none, required (`.env.example` sets `http://localhost:8000`) | API address |
| `API_KEY` | none, required | the `X-API-Key` value |
| `CB_USER`, `CB_PASS` | `Administrator` / `password` | Couchbase login |
| `HOST_KAFKA_BOOTSTRAP` | `localhost:9094` | Kafka, external listener |
| `HOST_CB_URL` | `couchbase://localhost?network=external` | Couchbase from the host |
| `HOST_REDIS_URL` | `redis://localhost:6380/0` | Redis from the host |

The host addresses have their own `HOST_` names because `.env` already holds the container addresses (`kafka:9092`, ...) under `KAFKA_BOOTSTRAP`, `CB_URL` and `REDIS_URL`.

## Layout

```text
tests/
  conftest.py        fixtures: clients, health gate, per-test ticker and cleanup, Allure Environment panel
  config.py          settings (see above)
  clients/           the only code that talks to the systems under test
    api_client.py      ApiClient: one method per endpoint
    kafka_client.py    KafkaClient: send to prices, worker progress, read prices.dlq
    couchbase_repo.py  CouchbaseRepo: get / remove analysis documents
    redis_client.py    RedisCache: get, TTL, delete cache keys
  factories.py       TickFactory: valid random ticks, rising / falling / stale / duplicate
  oracle.py          Oracle: the expected analysis document, computed from SPEC.md
  models.py          pydantic models of API responses (shape checks)
  wait.py            wait_until, wait_for_worker, wait_for_analysis
  report.py          action(): a log line and an Allure step for every client call
  contract/          API contract: auth, validation, status codes, response shapes
  pipeline/          POST -> worker -> document, business rules
  kafka/             partitioning, ordering, DLQ, dedup, stale ticks
  cache/             X-Cache, TTL, invalidation
```

The folder is a package: import as `from tests.wait import wait_for_worker`.

## Fixtures

| Fixture | Scope | What it gives you |
| --- | --- | --- |
| `api_client` | session | `ApiClient` that sends the right `X-API-Key` |
| `anon_client` | session | `ApiClient` with no `X-API-Key` header at all, for 401 tests. Use it rather than removing the header from `api_client`. |
| `kafka` | session | `KafkaClient` |
| `cb_repo` | session | `CouchbaseRepo` |
| `redis_cache` | session | `RedisCache` |
| `ticker` | test | a ticker no other test uses: `T` + 8 uppercase hex characters, cleaned up afterwards |
| `tickers_to_clean` | test | a list; append any extra ticker your test creates (uppercase) and it is cleaned up too |
| `health_check` | session, autouse | the health gate above |

**Cleanup:** after the test, teardown waits until the worker has handled every message already in `prices`, so a tick still in flight cannot re-create the document. Then it deletes the Couchbase document, then the Redis key, in that order, so a GET in between cannot re-cache the old document.

## Writing a test

### Through the API

```python
from http import HTTPStatus

from tests.factories import TickFactory
from tests.oracle import Oracle
from tests.wait import wait_for_worker


def test_rising_series_scores_above_five(api_client, kafka, cb_repo, ticker):
    factory, oracle = TickFactory(ticker), Oracle(ticker)

    for tick in factory.rising(3):
        response = api_client.post_price(tick.api_body())
        assert response.status_code == HTTPStatus.ACCEPTED, response.text
        oracle.accept(tick, event_id=response.json()["event_id"])  # the API makes its own id

    wait_for_worker(kafka)
    oracle.assert_matches(cb_repo.get_analysis(ticker))
```

### Straight to Kafka

Send to `prices` yourself when the test needs to control `event_id` (duplicates) or send something the API would reject (invalid messages). Use the ticker as the key, as the API does.

```python
tick = factory.next()
kafka.send_to_prices(tick.kafka_message(), key=ticker)
oracle.accept(tick)  # the Kafka message carries the factory's event_id

kafka.send_to_prices(factory.duplicate_of(tick).kafka_message(), key=ticker)
# not passed to the oracle: the worker must ignore it

wait_for_worker(kafka)
oracle.assert_matches(cb_repo.get_analysis(ticker))
```

### The DLQ

Take the DLQ's end offset **before** sending, then read from it afterwards. Other tests write to `prices.dlq` too, so keep only the records that contain your ticker.

```python
start = kafka.dlq_end_offset()
kafka.send_to_prices(f'{{"event_id": "x", "ticker": "{ticker}", "price": "abc", "ts": 1}}', key=ticker)
wait_for_worker(kafka)

records = [r for r in kafka.read_dlq(start) if ticker in r["original"]]
assert len(records) == 1
assert records[0]["error"]
```

`send_to_prices` sends a `str` or `bytes` exactly as given, and a `dict` as JSON.

### Waiting

The worker is asynchronous. Never `time.sleep`; poll with a timeout instead:

- **`wait_for_worker(kafka)`**: the default after sending ticks. Returns once the worker has committed every message that is in `prices` now, whether it accepted, ignored or dead-lettered them. The worker commits only after its Couchbase write and Redis `DEL`, so the document and the cache are final afterwards. It waits for the whole topic, including other xdist workers' messages.
- **`wait_for_analysis(api_client, ticker)`**: a wait through the public API only. Returns the JSON as soon as `GET /v1/analysis/{ticker}` returns 200. Use it after a single tick. Note that its successful GET puts the document into the Redis cache.
- **`wait_until(fn, timeout, msg)`**: anything else. Polls `fn()` until it returns something truthy, and returns that value; otherwise fails with `msg`. `msg` can be a function, so the message can show the last value seen.

## Helpers

### TickFactory (`factories.py`)

Valid ticks for one ticker: price > 0 with 2 decimals, and `ts` never goes back. Each `Tick` has `api_body()` (no `event_id`) and `kafka_message()` (with one).

| Method | Gives |
| --- | --- |
| `next(change_pct=None)` | the next tick; a random step of up to ±2%, or exactly `change_pct` |
| `series(n)` | `n` ticks of a random walk |
| `rising(n)`, `falling(n)` | `n` ticks, each strictly higher / lower than the last |
| `jump(pct)` | one tick `pct`% from the last price, e.g. `jump(30)` pushes the score past 10 |
| `same_ts()` | a new tick with the same `ts` as the last one (rule 6: accepted) |
| `duplicate_of(tick)` | same `event_id` as an accepted tick, but a new price and a newer `ts` (rule 5: ignored) |
| `stale()` | a tick with `ts` older than the last one, and a different price (rule 6: ignored) |

`duplicate_of()` and `stale()` do not move the factory forward, and change the price on purpose, so a wrongly accepted tick shows up in the document. The factory never feeds the oracle: the test decides which ticks the worker must accept.

### Oracle (`oracle.py`)

The expected analysis document, computed from SPEC.md without the worker's code. Call `oracle.accept(tick)` only for ticks the worker must accept; pass `event_id=` when the tick went through the API.

- `oracle.assert_matches(doc)`: compares 10 of the 11 fields (everything except `updated_at`).
- `assert_updated_at_between(doc, sent_at, read_at)`: checks `updated_at` falls between a time taken before the send and one taken after the read (use aware datetimes, `datetime.now(UTC)`).
- `oracle.window`, `sma_5`, `change_pct`, `score`, `summary`, `expected()`: the individual values, for assertions of your own.

### Models (`models.py`)

Pydantic models for response **shapes**; business values are asserted in tests.

- `PostPriceResponse`: exactly `{"event_id": "<canonical lowercase uuid4>"}`.
- `AnalysisDocument`: the analysis document (and each list item): every field, the right types, no extra keys, `updated_at` in ISO-8601 with `Z`.

```python
AnalysisDocument.model_validate(response.json())  # raises ValidationError on a wrong shape
```

### Clients (`clients/`)

Clients return raw results and assert nothing, so contract tests can inspect 401, 404 and 422 responses and their headers.

- **`ApiClient`**: `post_price(body)`, `get_analysis(ticker)` (the ticker is URL-escaped), `list_analysis(min_score=..., limit=...)`, `health()`. Each returns an `httpx.Response` and takes optional `headers=`, e.g. a wrong key. For anything else (a malformed body, another HTTP method), use `api_client.client` directly; it is reported the same way.
- **`KafkaClient`**: `send_to_prices(message, key)`, `dlq_end_offset()`, `read_dlq(start)`, `prices_end_offsets()`, `worker_committed_offsets()`, `worker_caught_up(end_offsets)`. Reading the DLQ never joins a consumer group and never commits, so it changes nothing in Kafka.
- **`CouchbaseRepo`**: `get_analysis(ticker)` (a dict, or `None`), `remove_analysis(ticker)`.
- **`RedisCache`**: `get(ticker)` (the cached JSON string, or `None`), `ttl(ticker)` (`-1` = no expiry, `-2` = no key), `delete(ticker)`.

## Reports

Every client call goes through `report.action()`: one INFO log line plus an Allure step with the request and response attached (JSON pretty-printed). Waits are Allure steps that span their polling. So:

- In the terminal, a failed test shows its log: every API call, Kafka send and Couchbase / Redis read, in order.
- In the Allure report (`make report`), each test has the same steps with attachments, and the Environment panel shows the addresses, the bug switches that are on, and the random seed.
- The API key is never logged or attached.

## Framework rules

The full list is in [CLAUDE.md](../CLAUDE.md#test-framework). The ones that matter when writing a test:

- Talk to Kafka, Couchbase, Redis and the API only through the fixtures and clients. Never import from `services/`.
- Use the `ticker` fixture; never a fixed ticker. The suite must pass with `pytest -n 4` and in any order.
- Wait with `wait.py`, never with `time.sleep`.
