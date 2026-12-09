# StockPulse

A practice project: a small Kafka/Couchbase/Redis pipeline that serves as the target for a pytest suite.
Claude builds the system and the test framework; I write the test cases.

@SPEC.md

## Rules

- Do not change the API contracts, business rules or bug switches in SPEC.md without asking me first.
- If SPEC.md is ambiguous or wrong, stop and ask. Don't guess.
- After each change, run it and show proof: `docker compose ps`, curl output, pytest output, or logs.
- Keep the code simple and readable. This is a test target, not a production system.
- Keep secrets out of the code. All config comes from env vars.

## Test framework

### Who owns what

- Claude builds and maintains the framework: `tests/clients/`, `tests/conftest.py`, `config.py`, `factories.py`, `models.py`, `wait.py`, `report.py`, `pytest.ini`, the test dependencies, and `tests/README.md`.
- I own the test cases (`test_*.py`) and `tests/oracle.py`. Claude may propose tests, point out coverage gaps, and review mine, but edits them only when I ask for a specific change. Each such request is a one-off, not a standing permission.
- Why the oracle stays mine: Claude wrote the worker, so an oracle by the same author would repeat its misreadings of SPEC.md.
- When Claude adds a framework feature, it may add one example test that shows how to use it, marked as an example in its docstring, for me to keep, rewrite or delete.

### Framework rules

- Only `tests/clients/` imports `confluent_kafka`, `couchbase` or `redis`, and only `api_client.py` and the health gate in `conftest.py` use `httpx`. Tests and fixtures go through the clients.
- Never import from `services/`. The suite sees the system from the outside, through the API and the infrastructure clients.
- Clients return raw results and assert nothing; assertions belong in tests. Every client action is reported through `report.action` (log line + Allure step). The API key is never logged or attached.
- Every test gets its own ticker (`T` + 8 uppercase hex) and cleanup of its Couchbase document and Redis key.
- The suite must pass with `pytest -n 4` and with pytest-randomly: no shared state between tests, no reliance on test order.
- Wait by polling with a timeout and a failure message (`wait.py`); no bare `time.sleep` in tests or fixtures.
- Don't change what an existing fixture or helper does in a way that changes what my tests check. If a framework change needs that, ask first.
- Proof after a framework change: `pytest -n 4` passes against a fresh `make up`. If the change touches waits, fixtures or clients, `make mutation` shows the same red/green table as before (or explain each difference).

## Commands

- `make up`: start everything and wait until healthy
- `make down`: stop and remove volumes
- `make logs`: follow logs
- `make smoke`: end-to-end check
- `make mutation`: run the suite once per bug switch
- `pytest`: run the test suite (on the host)
