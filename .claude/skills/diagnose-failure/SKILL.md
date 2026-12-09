---
name: diagnose-failure
description: Find out whose bug a failing StockPulse test is (the system, the test, the oracle, the framework, or an infrastructure flake) and prove it with log evidence and a replay command. Works from a local pytest failure, a red `make mutation` row (reports/mutation/), or a red GitHub Actions run. Use it whenever a test fails or errors and the cause isn't obvious, when CI or make mutation goes red unexpectedly, when the user pastes a pytest traceback or asks "why did this fail", "is this a real bug", "is it the test or the code", or "is this flaky". Diagnoses only; it changes no code.
---

# diagnose-failure

The goal is one verdict, backed by evidence:

| Verdict | Meaning | Who fixes it |
| --- | --- | --- |
| **Expected catch** | A bug switch is on, and the failure is that switch's effect | Nobody: the suite works |
| **System bug** | api or worker contradicts SPEC.md; the test and oracle are right | Claude (system code), after showing the user |
| **Test bug** | The test expects something SPEC.md doesn't say, or waits or reads wrongly | The user (test files are theirs) |
| **Oracle bug** | `oracle.py` computes a wrong expected value | The user |
| **Framework bug** | A client, fixture, wait or factory misbehaves | Claude, with the **framework-change** skill |
| **Infrastructure flake** | A timeout or connection error from the stack, not from the logic | Usually nobody; the stack needs a look if it repeats |
| **SPEC ambiguity** | Two readings of SPEC.md are both reasonable | Stop and ask the user (CLAUDE.md) |

Don't change any code during the diagnosis. Fixes come after the verdict, by whoever owns the file.

## 1. Collect the failure

From wherever it failed, get: the **test node id**, the **assertion or error**, the **seed**, **which bug switches were on**, and the test's **captured log**.

**Local pytest:** the terminal output has the traceback and "Captured log call": every API call, Kafka send and Couchbase/Redis read, in order, with host-local timestamps. The seed is in the header: `Using --randomly-seed=N`.

**`make mutation`:** `reports/mutation/runs.tsv` has one row per run (label, switch, service, seed, exit code, failed tests), and `reports/mutation/logs/<label>.log` the full output. The row's `switch` column tells which switch was on. In the `baseline` row, none was.

**GitHub Actions:**

```bash
gh run view <run-id> --log-failed | tail -100
gh run download <run-id> -n test-report-<run_number> -D reports/ci-<run-id>
```

The artifact holds `pytest.log`, `compose.log` (every container's log) and the Allure results.

**Switches on locally:**

```bash
docker compose logs api worker | grep "BUG SWITCH ON" || echo "no switch on"
```

## 2. Follow the ticker through the system

Every test uses its own ticker (`T` + 8 hex characters). Find it in the captured log, then follow it through the worker. The worker logs one `outcome=` line per message:

```bash
docker compose logs --no-log-prefix worker | grep -E "T1A2B3C4D|outcome=dlq|ERROR|WARNING"
docker compose logs --no-log-prefix api | grep -E "T1A2B3C4D|ERROR|WARNING"
```

(For CI, grep `compose.log` instead.)

| `outcome=` | Meaning |
| --- | --- |
| `accepted` | written; the line shows `price`, `window`, `score` |
| `duplicate` | rule 5: `event_id` already seen |
| `stale` | rule 6: `ts` older than `last_ts` |
| `dlq` | rule 7: invalid, sent to `prices.dlq` with `reason=` |
| `dropped` | invalid and **not** sent to the DLQ (`BUG_SWALLOW_INVALID`) |

DLQ and dropped lines show only `partition=`/`offset=` and the reason, not the ticker. Match them by time, or by the reason the test should cause.

Compare what the test sent (its log) with what the worker decided (`outcome=`), and with what SPEC.md says it should decide. Most verdicts are visible right here.

Timestamps: container logs are UTC; the test log uses the host's local time. Convert before matching by time.

**Logs that are gone:** `docker compose logs` only shows the current container. `make mutation` recreates api and worker for every switch, so by the end, the logs of earlier switches are gone. In that case, reproduce (step 3) instead.

## 3. Reproduce

pytest-randomly reseeds `random` before every test, so running the test alone with the same seed produces the same tick data:

```bash
.venv/Scripts/python.exe -m pytest "<node id>" -p no:cacheprovider --alluredir=reports/diagnose-allure --randomly-seed=<seed>
```

Use a separate `--alluredir`: `pytest.ini` empties `reports/allure-results` on every run. Use the **stack-up** skill first if the stack isn't running.

If a switch was on, turn the same one on for the replay, and always restore the service afterwards:

```bash
env BUG_X=1 docker compose up -d --wait --force-recreate worker
# ... replay ...
docker compose up -d --wait --force-recreate worker
docker compose logs worker | grep "BUG SWITCH ON" || echo "worker clean"
```

- **Fails again with the same seed:** deterministic. Go to step 4.
- **Passes alone, but failed under `-n 4`:** interference between tests or timing. Run the full suite under `-n 4` a few times, and suspect shared tickers, waits that don't cover other workers' messages, or cleanup.
- **Passes, and doesn't fail again in ~5 runs:** probably a flake. Check `docker compose ps` for restarts, and the worker log for `retry`, `FatalError` or Couchbase warnings around the failure time.

## 4. Decide

Work through the candidates in this order, and stop at the first one the evidence proves:

1. **Expected catch:** a switch was on, and the failure is exactly its effect: the worker accepted the duplicate under `BUG_NO_DEDUP`, the TTL is -1 under `BUG_CACHE_NO_TTL`. Not a bug.
2. **Infrastructure flake:** a `wait_for_worker` timeout while the worker was restarting or retrying, connection refused, a Couchbase timeout. The logic never ran, so it proves nothing about the code.
3. **Test bug:** the expectation contradicts SPEC.md, or the test checks too early (`wait_for_analysis` before an ignored tick was processed), reads a lowercase key, or takes the DLQ offset after the send. The `review-test` skill's checklist lists the usual cases.
4. **Oracle bug:** the worker's value follows SPEC.md and the oracle's doesn't. Recompute that one field by hand from the sent prices, following the SPEC rule, and show the calculation.
5. **Framework bug:** a client reported something that isn't true (compare it with a direct read), a wait returned before its condition held, or cleanup removed something too early.
6. **System bug:** the worker's `outcome=` or written values, or the api's response, contradict a SPEC.md rule, and no switch explains it. Find the line in `services/` responsible.
7. **SPEC ambiguity:** the system and the test each follow a reasonable reading of SPEC.md. Stop and ask the user which reading is right.

## 5. Report

```markdown
## Diagnosis: <node id>
**Verdict:** <one from the table> · **Fix belongs to:** <who>

**What failed:** <the assertion, in one line: expected X, got Y>
**Why:** <two or three sentences, linking the evidence to the SPEC rule>

**Evidence**
- test log: `<the relevant lines>`
- worker log: `<outcome=... lines>`
- SPEC.md: <rule n, quoted briefly>
- <for system or framework bugs: [file.py:line](services/...#Lline)>

**Replay:** `<the exact command, with seed and switch>`
**Next step:** <what to do, and by whom>
```

When several tests failed together, diagnose one, then check whether the others share its cause (same switch, same time window, same helper) before diagnosing them one by one. Report them together where they do.
