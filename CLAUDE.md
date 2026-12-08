# StockPulse

A practice project: a small Kafka/Couchbase/Redis pipeline that serves as the target for a hand-written pytest suite.

@SPEC.md

## Rules

- Build the system only. Never write or modify files in `tests/`; I write the tests myself.
- Do not change the API contracts, business rules or bug switches in SPEC.md without asking me first.
- If SPEC.md is ambiguous or wrong, stop and ask. Don't guess.
- After each change, run it and show proof: `docker compose ps`, curl output, or logs.
- Keep the code simple and readable. This is a test target, not a production system.
- Keep secrets out of the code. All config comes from env vars.

## Commands

- `make up`: start everything and wait until healthy
- `make down`: stop and remove volumes
- `make logs`: follow logs
- `make smoke`: end-to-end check
- `make mutation`: run the suite once per bug switch
- `pytest`: run the test suite (on the host)
