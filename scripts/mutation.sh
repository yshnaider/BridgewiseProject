#!/usr/bin/env bash
# Mutation check: does the test suite catch each bug switch?
#   1. Run pytest with every switch off. It must pass, otherwise stop: the report would mean nothing.
#   2. For each switch: recreate its service with only that switch on, run pytest,
#      record red (caught) or green (missed), recreate the service clean.
#   3. Print a table. Pytest exit code 5 ("no tests collected") is reported as "no tests", not red.
#
# Allure report per run: reports/mutation/<baseline|SWITCH>.html, built from the raw
# results in reports/mutation/results/<label>/ by the allure CLI (skipped if it is missing).
#
# Config: PY (python with pytest, default: the .venv one), PYTEST_ARGS (default "-q -n 4").
set -uo pipefail

cd "$(dirname "$0")/.."
PY="${PY:-$(ls .venv/Scripts/python.exe .venv/bin/python 2>/dev/null | head -1)}"
PY="${PY:-python3}"
read -r -a PYTEST_ARGS <<< "${PYTEST_ARGS:--q -n 4}"

# switch:service, in the order of SPEC.md
SWITCHES=(
  BUG_NO_DEDUP:worker
  BUG_ACCEPT_STALE:worker
  BUG_WINDOW_6:worker
  BUG_NO_CLAMP:worker
  BUG_SUMMARY_SIGN:worker
  BUG_SWALLOW_INVALID:worker
  BUG_NO_CACHE_INVALIDATION:worker
  BUG_CACHE_NO_TTL:api
  BUG_LIST_NO_AUTH:api
)

# A switch exported in this shell would leak into every "clean" service.
for entry in "${SWITCHES[@]}"; do unset "${entry%%:*}"; done

LOGS=$(mktemp -d)
REPORTS=reports/mutation
rm -rf "$REPORTS"   # only this run's reports, never a mix with an older run

# recreate <service> [SWITCH]: start a fresh container, with SWITCH=1 if given, and prove
# from its startup log that exactly that switch is on (none for a clean start).
recreate() {
  local service=$1 switch=${2:-}
  if [ -n "$switch" ]; then
    env "$switch=1" docker compose up -d --wait --force-recreate "$service" >"$LOGS/compose.log" 2>&1
  else
    docker compose up -d --wait --force-recreate "$service" >"$LOGS/compose.log" 2>&1
  fi || { echo "docker compose failed for $service:"; cat "$LOGS/compose.log"; return 1; }
  local on
  on=$(docker compose logs "$service" 2>/dev/null | grep -o 'BUG SWITCH ON: [A-Z_0-9]*' | sed 's/.*: //' | sort -u | tr '\n' ' ')
  if [ "${on% }" != "$switch" ]; then
    echo "$service: expected switches on: '${switch:-none}', the service logged: '${on:-none}'"
    echo "Is a BUG_* switch set to 1 in .env?"
    return 1
  fi
}

restore() {
  echo; echo "restoring api and worker with every switch off"
  recreate api && recreate worker
}

# run_pytest <label>: run the suite, keep its output and an Allure report, return pytest's exit code.
run_pytest() {
  "$PY" -m pytest "${PYTEST_ARGS[@]}" --alluredir="$REPORTS/results/$1" >"$LOGS/$1.log" 2>&1
  local code=$?
  allure_html "$1"
  return $code
}

# allure_html <label>: one self-contained HTML file, $REPORTS/<label>.html. A failure here
# never changes the pytest result.
allure_html() {
  command -v allure >/dev/null || return 0
  allure generate "$REPORTS/results/$1" -o "$REPORTS/tmp-$1" --clean --single-file >>"$LOGS/$1.log" 2>&1     && mv "$REPORTS/tmp-$1/index.html" "$REPORTS/$1.html"
  rm -rf "$REPORTS/tmp-$1"
}

last_line() { grep -E 'passed|failed|error|no tests ran' "$LOGS/$1.log" | tail -1 | tr -d '=' | sed 's/^ *//;s/ *$//'; }

echo "pytest: $PY -m pytest ${PYTEST_ARGS[*]}   (full output in $LOGS)"
echo

# ---------------------------------------------------------------- 1. baseline
echo "baseline: every switch off"
recreate api && recreate worker || exit 1
run_pytest baseline; code=$?
if [ "$code" -ne 0 ]; then
  echo "baseline run did not pass (pytest exit code $code): $(last_line baseline)"
  echo "Fix the suite or the system first; a mutation report would mean nothing."
  echo "--- output: $LOGS/baseline.log (Allure: $REPORTS/baseline.html)"; tail -20 "$LOGS/baseline.log"
  exit 1
fi
echo "  green: $(last_line baseline)"
echo

# Whatever happens from here (failure, Ctrl+C), leave the services clean.
trap restore EXIT

# ---------------------------------------------------------------- 2. one switch at a time
RESULTS=()
for entry in "${SWITCHES[@]}"; do
  switch=${entry%%:*}; service=${entry#*:}
  echo "$switch ($service)"
  recreate "$service" "$switch" || exit 1
  run_pytest "$switch"; code=$?
  case $code in
    0) result="green (missed)" ;;
    5) result="no tests" ;;
    *) result="red (caught)" ;;
  esac
  echo "  $result: $(last_line "$switch")"
  RESULTS+=("$switch|$service|$result|$code|$(last_line "$switch")")
  recreate "$service" || exit 1
done

# ---------------------------------------------------------------- 3. report
trap - EXIT
echo
printf '%-27s %-7s %-15s %-5s %s\n' SWITCH SERVICE RESULT EXIT PYTEST
printf '%-27s %-7s %-15s %-5s %s\n' ------ ------- ------ ---- ------
caught=0
for row in "${RESULTS[@]}"; do
  IFS='|' read -r switch service result code summary <<< "$row"
  printf '%-27s %-7s %-15s %-5s %s\n' "$switch" "$service" "$result" "$code" "$summary"
  [ "$result" = "red (caught)" ] && caught=$((caught + 1))
done
echo
echo "caught $caught of ${#SWITCHES[@]} bug switches. Full pytest output: $LOGS"
if command -v allure >/dev/null; then
  echo "Allure report per run: $REPORTS/<baseline|SWITCH>.html"
else
  echo "No HTML reports: allure CLI not found (scoop install allure). Raw results: $REPORTS/results/"
fi
