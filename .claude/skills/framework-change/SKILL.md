---
name: framework-change
description: The proof workflow for changing the StockPulse test framework (tests/conftest.py, tests/clients/, wait.py, factories.py, models.py, config.py, report.py, pytest.ini, test dependencies). Runs pytest -n 4, and for changes to waits, fixtures or clients, records a `make mutation` table from before the change and one after, and compares them switch by switch with a bundled script. Use it whenever Claude edits any of those files, before calling the change done, committing it or opening a PR, and whenever the user asks whether a framework change "still catches the same bugs", "broke the mutation results" or "changed what the suite detects". Not for edits to test_*.py or oracle.py, which the user writes.
---

# framework-change

CLAUDE.md asks for this proof after any framework change:

- `pytest -n 4` passes against the stack started by `make up`;
- if the change touches **waits, fixtures or clients**, `make mutation` shows the same red/green table as before, or each difference is explained.

The mutation table is the point. A framework change can hide a bug without failing any test: a wait that returns too early, a cleanup that deletes the evidence, or a client that swallows an error all leave the suite green while it catches less. Only a before/after comparison shows that.

## 1. Which proof does this change need?

| Changed | Proof |
| --- | --- |
| `conftest.py`, `wait.py`, anything in `clients/` | pytest -n 4 **and** the mutation comparison |
| `factories.py`, `models.py`, `config.py`, `report.py`, `pytest.ini`, dependencies | pytest -n 4. Also run the comparison when the change can alter what a test sees: the shape of generated ticks, what a model accepts, timeouts. If unsure, run it; it takes a few minutes. |
| `test_*.py`, `oracle.py` | Not a framework change. Those are the user's files: don't edit them unless the user asked for that specific change. |
| `services/` changed in the same diff | Split it first. A mutation comparison mixing a system change and a framework change can't say which one moved a switch. |

## 2. Get the stack up

Use the **stack-up** skill: it handles the PATH, Docker Desktop and the health proof. Use the Bash tool (Git Bash) for every command below, with stack-up's PATH line at the start of each call.

## 3. The "before" table

Use the **same `MUTATION_REPEATS` on both sides**. Use 3: with a single run per switch, one flaky catch looks like a change.

`scripts/mutation.sh` empties `reports/mutation/` at the start of every run, so copy each result aside straight away.

**If you haven't edited anything yet** (best: plan for this), run it on the current tree:

```bash
MUTATION_REPEATS=3 make mutation
rm -rf reports/mutation-before && cp -r reports/mutation reports/mutation-before
```

**If the change is already made,** run the old framework from a git worktree. Compose's project name is pinned (`name: stockpulse`), so the worktree drives the same stack:

```bash
REPO=$PWD                          # the main checkout: its .venv is the one to use
BASE=$(git merge-base HEAD main)   # or HEAD, when the change is only uncommitted edits
WT=$(mktemp -d)/stockpulse-before
git worktree add --detach "$WT" "$BASE"
cp .env "$WT/.env"                 # gitignored, so the worktree doesn't have it
(cd "$WT" && MUTATION_REPEATS=3 PY="$REPO/.venv/Scripts/python.exe" bash scripts/mutation.sh)
rm -rf reports/mutation-before && cp -r "$WT/reports/mutation" reports/mutation-before
git worktree remove --force "$WT"
```

Keep `REPO` as a separate variable. Writing `PY="$PWD/..."` inside the parentheses expands `$PWD` *after* the `cd`, so it points into the worktree, which has no `.venv`, and every pytest run fails with exit code 127. The worktree runs the old `tests/` against the services the stack already runs.

Check that the run reached the switch table (the output ends with `caught N of 9 bug switches`). If it stopped at "baseline did not pass", look at `reports/mutation-before/logs/baseline.log` before going on.

If the "before" run stops at its own baseline (the suite fails with every switch off), there is no valid reference. Report that and stop: the suite was already broken before this change.

## 4. The "after" table

```bash
MUTATION_REPEATS=3 make mutation
rm -rf reports/mutation-after && cp -r reports/mutation reports/mutation-after
```

The baseline step of `make mutation` is `pytest -q -n 4` with every switch off, so a green baseline here is also the pytest -n 4 proof. If the change doesn't need the comparison (step 1), just run `.venv/Scripts/python.exe -m pytest -n 4`.

If the "after" baseline fails, the change broke the suite: fix that first. The failing output is in `reports/mutation/logs/baseline.log`.

## 5. Compare

```bash
.venv/Scripts/python.exe .claude/skills/framework-change/scripts/compare_mutation.py reports/mutation-before reports/mutation-after
```

It prints each switch's result before and after, marks the changes, and for each changed switch lists the tests that failed in each run. Exit code 0 means no differences; 1 means some.

For each difference, find out why. Read `reports/mutation-after/logs/<SWITCH>.log`, and the same log in `mutation-before`:

- **red → green, or a caught switch became a flaky catch:** the suite now misses a bug it used to catch. Treat this as a regression in the change, even if pytest is green. Look for a wait that returns before the worker is done, cleanup that runs too early, or a client that hides an error or a status code. Fix it, or, if the change is intended anyway, ask the user before going on.
- **green → red:** the suite catches something new. Check that it's a real catch. The failing test should fail on an assertion about the bug's effect, not on a timeout, a connection error or a fixture error. An infrastructure failure only makes the switch look caught.
- **Flaky on either side:** run again with `MUTATION_REPEATS=5` on both sides before drawing a conclusion.

## 6. Report

Give the user:

1. The commands you ran, with `MUTATION_REPEATS`.
2. The pytest summary line of the "after" baseline (e.g. `56 passed in 2.05s`).
3. The comparison table as printed.
4. One line per changed switch: what changed, which tests, and why.

`reports/` is gitignored, so the before/after copies stay local. Leave them there: the user may want to open the per-run Allure reports (`reports/mutation-*/<label>.html`).
