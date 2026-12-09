"""Compare two `make mutation` runs, switch by switch.

    python compare_mutation.py <before_dir> <after_dir>

Each directory is a copy of reports/mutation/ (it holds switches.tsv and runs.tsv).
Prints one row per switch with its result before and after, then, for every switch
whose result changed, the tests that failed in each run.

Exit code: 0 when every switch has the same result, 1 when any differ, 2 on bad input.
"""

import csv
import sys
from pathlib import Path
from typing import NoReturn


def bad_input(message: str) -> NoReturn:
    print(message, file=sys.stderr)
    sys.exit(2)


def read_tsv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def load(directory: Path) -> tuple[dict[str, dict[str, str]], dict[str, list[str]]]:
    """switch -> its switches.tsv row; label -> failed tests, from runs.tsv."""
    for name in ("switches.tsv", "runs.tsv"):
        if not (directory / name).is_file():
            bad_input(f"{directory}: no {name}. Is this a copy of reports/mutation/ from a finished run?")
    switches = {row["switch"]: row for row in read_tsv(directory / "switches.tsv")}
    if not switches:
        # mutation.sh stops before any switch when its baseline (every switch off) fails.
        bad_input(f"{directory}: switches.tsv has no rows, so that mutation run stopped early, "
                  f"usually at its baseline. See {directory / 'logs' / 'baseline.log'}. Nothing to compare.")
    failed = {
        row["label"]: [t for t in row["failed_tests"].split(";") if t]
        for row in read_tsv(directory / "runs.tsv")
    }
    return switches, failed


def failed_tests(failed: dict[str, list[str]], switch: str) -> list[str]:
    """Every test that failed in any run of this switch (labels SWITCH, SWITCH-run2, ...)."""
    tests = set()
    for label, names in failed.items():
        if label == switch or label.startswith(f"{switch}-run"):
            tests.update(names)
    return sorted(tests)


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    before_dir, after_dir = Path(sys.argv[1]), Path(sys.argv[2])
    before, before_failed = load(before_dir)
    after, after_failed = load(after_dir)

    runs_before = {row["runs"] for row in before.values()}
    runs_after = {row["runs"] for row in after.values()}
    if runs_before != runs_after:
        print(f"WARNING: runs per switch differ (before {runs_before}, after {runs_after}); "
              "use the same MUTATION_REPEATS on both sides for a fair comparison.\n")

    switches = list(before) + [s for s in after if s not in before]
    width = max(len(s) for s in switches)
    print(f"{'SWITCH':<{width}}  {'BEFORE':<18}  {'AFTER':<18}  CHANGE")
    changed = []
    for switch in switches:
        b = before.get(switch, {}).get("result", "(not run)")
        a = after.get(switch, {}).get("result", "(not run)")
        mark = "" if a == b else "<-- changed"
        if mark:
            changed.append(switch)
        print(f"{switch:<{width}}  {b:<18}  {a:<18}  {mark}")

    print()
    if not changed:
        print(f"Same result for all {len(switches)} switches.")
        return 0

    print(f"{len(changed)} switch(es) changed:")
    for switch in changed:
        print(f"\n{switch}")
        print(f"  before: {', '.join(failed_tests(before_failed, switch)) or 'no test failed'}")
        print(f"  after:  {', '.join(failed_tests(after_failed, switch)) or 'no test failed'}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
