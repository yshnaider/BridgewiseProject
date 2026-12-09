---
name: review-test
description: Review a hand-written StockPulse test (any tests/**/test_*.py) without editing it. Checks it against the framework rules and the SPEC.md rule it targets, runs it repeatedly with fresh seeds alone and in the full suite under -n 4, and turns on the bug switch it should catch to prove it goes red. Reports findings ranked by severity, with line references. Use it whenever the user asks to review, check or look over a test, asks "is this test OK / flaky / good enough", wants feedback before committing tests, or has just written a test for a rule or a mutation gap, even if they only say "take a look at test_cache.py". Not for framework files (use framework-change) or for diagnosing a test that already failed (use diagnose-failure).
---

# review-test

The user writes the test cases; Claude reviews them. **Don't edit the test or `oracle.py`** (CLAUDE.md). Report findings and suggest changes in words, or as short snippets in the reply. If the user then asks for a specific change, that change is a one-off.

A good review answers three questions:
1. Does the test follow the framework rules, so it stays reliable under `-n 4` and random order?
2. Does it test what SPEC.md says, and fail when the system is wrong?
3. Is it stable: does it pass every time on a healthy system?

## 1. Read

- The test (or the tests the user named), and its module docstring.
- The SPEC.md rule or contract it targets. Name the rule ("rule 6, stale ticks") in the report.
- Which **bug switch** should make it fail, if any (SPEC.md "Bug switches"). A test that no switch can turn red may still be useful (contract tests, shapes), but say so.
- The helpers it uses, when a finding depends on how they work: `tests/README.md` describes them, and the code is in `tests/`.

## 2. Checklist

Check every point and report only what's wrong or risky; don't list the passes.

**Isolation**
- Uses the `ticker` fixture, or appends any extra ticker to `tickers_to_clean` (uppercase). No fixed tickers, no module-level state shared between tests, no reliance on test order.
- Ticker case: the API uppercases on POST, Couchbase and Redis keys are uppercase. Reading `cb_repo` or `redis_cache` with `ticker.lower()` finds nothing.

**Access**
- Goes through fixtures and clients only. No direct `confluent_kafka`, `couchbase`, `redis` or `httpx` imports in test files, and nothing from `services/`.
- Kafka sends use `key=ticker`. Without the key, ticks spread over 3 partitions and their order is no longer guaranteed.

**Waits**
- No `time.sleep`.
- After sending a tick the worker must **ignore** (duplicate, stale, invalid), it uses `wait_for_worker`, not `wait_for_analysis`. `wait_for_analysis` returns as soon as a document exists, before the ignored tick is processed. The test then passes even when the worker wrongly accepts it: a false green.
- `wait_for_analysis` does a 200 GET, which stores the document in Redis. A test that expects the next GET to be a `MISS` must not use it.
- DLQ: `dlq_end_offset()` is taken **before** the send, and records are filtered by the test's ticker (`ticker in r["original"]`).

**Expected values**
- Oracle: `oracle.accept()` only for ticks the worker must accept; `event_id=` from the 202 response for ticks sent through the API. Ignored ticks are visibly not passed to it.
- Prefer `oracle.assert_matches()` to hand-computed numbers. A number copied from a manual calculation repeats the reviewer's own reading of SPEC and can't tell rounding mistakes apart.
- `updated_at` checked with `assert_updated_at_between`, not an exact value.
- Status checks carry the body as the message (`assert r.status_code == 202, r.text`), so a failure shows why.

**Does it catch the bug?**
- Would the assertion fail if the system did the wrong thing? For example, a duplicate that keeps the same price and ts as the original changes nothing even when accepted. (`duplicate_of()` changes both on purpose; a hand-built duplicate may not.)
- Does catching the bug depend on random data? `series(n)` is a random walk: `BUG_SUMMARY_SIGN` is only visible on a falling series, and `BUG_NO_CLAMP` only when `|change_pct| > 10`. Use `rising`, `falling` or `jump(pct)` so every seed hits the case. Otherwise the result is a "flaky catch" in `make mutation`.

**Readability**
- The docstring names the rule and the behaviour. Parametrize ids say which case failed (`id="price-zero"`).

## 3. Run it

Use the **stack-up** skill first. Run everything from the Bash tool with stack-up's PATH line. Pass a separate `--alluredir`: `pytest.ini` empties `reports/allure-results` on every run, and that may hold the user's last report.

```bash
PY=.venv/Scripts/python.exe
ARGS="-q -p no:cacheprovider --alluredir=reports/review-allure"
NODE="tests/cache/test_cache.py::test_new_tick_invalidates_cache"   # or a file, or -k
```

**a) Alone, 5 seeds.** pytest-randomly reseeds `random` before each test, so each seed is different tick data:

```bash
for i in 1 2 3 4 5; do seed=$(( (RANDOM << 15) | RANDOM )); $PY -m pytest "$NODE" $ARGS --randomly-seed=$seed > /tmp/review-$seed.log 2>&1; echo "seed $seed exit $?"; done
```

**b) In the full suite under `-n 4`, twice.** This catches interference with other tests:

```bash
for i in 1 2; do $PY -m pytest -n 4 $ARGS 2>&1 | tail -1; done
```

**c) With its bug switch on** (skip when no switch applies). Confirm the test goes red, then put the service back clean:

```bash
SWITCH=BUG_NO_CACHE_INVALIDATION; SERVICE=worker   # from SPEC.md "Bug switches"
env $SWITCH=1 docker compose up -d --wait --force-recreate $SERVICE
$PY -m pytest "$NODE" $ARGS -p no:randomly; echo "exit $?"
docker compose up -d --wait --force-recreate $SERVICE
docker compose logs $SERVICE | grep "BUG SWITCH ON" || echo "$SERVICE clean"
```

Always run the restore lines, even when an earlier step failed. A service left with a switch on makes every later run fail.

If (a) or (b) fails, that's a finding in itself. Use **diagnose-failure** to find out whose bug it is before reporting it.

## 4. Report

```markdown
## Review: <test name(s)>
Targets: <SPEC rule / contract> · should catch: <BUG_X | none>

### Must fix
- [test_x.py:42](tests/.../test_x.py#L42): <problem>. <Why it matters: what goes wrong, under which seed or switch>. <Suggested change>.

### Should fix
- ...

### Nits
- ...

### Runs
| Run | Result |
| --- | --- |
| alone, 5 seeds | 5/5 passed |
| full suite -n 4, ×2 | 56 passed, 56 passed |
| BUG_X on | red: <failing assertion, one line> |
```

- **Must fix:** the test can pass while the system is wrong, fails on a healthy system, or breaks the framework rules.
- **Should fix:** works today but is fragile (depends on random data, unclear failure message).
- **Nits:** style and naming.

Leave out empty sections. If there are no findings, say so in one line above the run table.
