#!/usr/bin/env bash
# Mutation check: does the test suite catch each bug switch?
#   1. Run pytest with every switch off. It must pass, otherwise stop: the report would mean nothing.
#   2. For each switch: recreate its service with only that switch on, run pytest,
#      record red (caught) or green (missed), recreate the service clean.
#   3. Print a table. Pytest exit code 5 ("no tests collected") is reported as "no tests", not red.
#
# MUTATION_REPEATS=N (default 1): run pytest N times per step, each with its own random seed
# (pytest-randomly). A switch caught in some runs only is a "flaky catch k/N": the suite caught
# it by luck of the random data or order. The baseline must pass all N runs.
#
# Output in reports/mutation/ (emptied at the start of every run):
#   switches.tsv  one row per switch: result and how many runs caught it
#   runs.tsv      one row per pytest run: label, switch, service, seed, exit code, failed tests
#   logs/         full pytest output per run (<label>.log)
#   <label>.html  Allure report per run (needs the allure CLI); raw results in results/<label>/
#   label = baseline or SWITCH, with -run<k> added for runs after the first
#
# Config: PY (python with pytest, default: the .venv one), PYTEST_ARGS (default "-q -n 4"),
# MUTATION_REPEATS (default 1).
set -uo pipefail

cd "$(dirname "$0")/.." || exit 1
PY="${PY:-$(ls .venv/Scripts/python.exe .venv/bin/python 2>/dev/null | head -1)}"
PY="${PY:-python3}"
read -r -a PYTEST_ARGS <<< "${PYTEST_ARGS:--q -n 4}"
REPEATS="${MUTATION_REPEATS:-1}"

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

REPORTS=reports/mutation
LOGS=$REPORTS/logs
rm -rf "$REPORTS"   # only this run's reports, never a mix with an older run
mkdir -p "$LOGS"
printf 'label\tswitch\tservice\tseed\texit_code\tfailed_tests\n' > "$REPORTS/runs.tsv"
printf 'switch\tservice\tresult\tcaught_runs\truns\n' > "$REPORTS/switches.tsv"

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

# allure_html <label>: one self-contained HTML file, $REPORTS/<label>.html. A failure here
# never changes the pytest result.
allure_html() {
  command -v allure >/dev/null || return 0
  allure generate "$REPORTS/results/$1" -o "$REPORTS/tmp-$1" --clean --single-file >>"$LOGS/$1.log" 2>&1 \
    && mv "$REPORTS/tmp-$1/index.html" "$REPORTS/$1.html"
  rm -rf "$REPORTS/tmp-$1"
}

last_line() { grep -E 'passed|failed|error|no tests ran' "$LOGS/$1.log" | tail -1 | tr -d '=' | sed 's/^ *//;s/ *$//'; }

# run_step <name> <switch or -> <service or ->: run pytest REPEATS times, each with a new seed.
# Sets RED (runs that failed), NO_TESTS (runs with exit code 5), CODES ("1 1 0"), FIRST_LABEL
# (the first red run, else the first run).
run_step() {
  local name=$1 switch=$2 service=$3 k label seed code failed
  RED=0; NO_TESTS=0; CODES=""; FIRST_LABEL=$name
  for ((k = 1; k <= REPEATS; k++)); do
    label=$name; [ "$k" -gt 1 ] && label="$name-run$k"
    seed=$(( (RANDOM << 15) | RANDOM ))
    "$PY" -m pytest "${PYTEST_ARGS[@]}" -rfE --randomly-seed="$seed" \
      --alluredir="$REPORTS/results/$label" >"$LOGS/$label.log" 2>&1
    code=$?
    allure_html "$label"
    failed=$(grep -E '^(FAILED|ERROR) ' "$LOGS/$label.log" | awk '{print $2}' | sort -u | paste -sd ';' -)
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$label" "$switch" "$service" "$seed" "$code" "$failed" >> "$REPORTS/runs.tsv"
    CODES="$CODES $code"
    case $code in
      0) ;;
      5) NO_TESTS=$((NO_TESTS + 1)) ;;
      *) RED=$((RED + 1)); [ "$RED" -eq 1 ] && FIRST_LABEL=$label ;;
    esac
  done
  CODES=${CODES# }
}

echo "pytest: $PY -m pytest ${PYTEST_ARGS[*]}, $REPEATS run(s) per step   (full output in $LOGS)"
echo

# ---------------------------------------------------------------- 1. baseline
echo "baseline: every switch off"
recreate api && recreate worker || exit 1
run_step baseline - -
if [ "$RED" -ne 0 ] || [ "$NO_TESTS" -ne 0 ]; then
  echo "baseline did not pass in every run (exit codes: $CODES): $(last_line "$FIRST_LABEL")"
  echo "Fix the suite or the system first; a mutation report would mean nothing."
  echo "--- output: $LOGS/$FIRST_LABEL.log (seed in $REPORTS/runs.tsv)"; tail -20 "$LOGS/$FIRST_LABEL.log"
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
  run_step "$switch" "$switch" "$service"
  if [ "$RED" -eq "$REPEATS" ]; then result="red (caught)"
  elif [ "$RED" -gt 0 ]; then result="flaky catch $RED/$REPEATS"
  elif [ "$NO_TESTS" -eq "$REPEATS" ]; then result="no tests"
  else result="green (missed)"
  fi
  echo "  $result: $(last_line "$FIRST_LABEL")"
  RESULTS+=("$switch|$service|$result|$CODES|$(last_line "$FIRST_LABEL")")
  printf '%s\t%s\t%s\t%s\t%s\n' "$switch" "$service" "$result" "$RED" "$REPEATS" >> "$REPORTS/switches.tsv"
  recreate "$service" || exit 1
done

# ---------------------------------------------------------------- 3. report
trap - EXIT
echo
printf '%-27s %-7s %-17s %-6s %s\n' SWITCH SERVICE RESULT EXIT PYTEST
printf '%-27s %-7s %-17s %-6s %s\n' ------ ------- ------ ---- ------
caught=0; flaky=0
for row in "${RESULTS[@]}"; do
  IFS='|' read -r switch service result codes summary <<< "$row"
  printf '%-27s %-7s %-17s %-6s %s\n' "$switch" "$service" "$result" "$codes" "$summary"
  case $result in
    "red (caught)") caught=$((caught + 1)) ;;
    flaky*) flaky=$((flaky + 1)) ;;
  esac
done
echo
echo "caught $caught of ${#SWITCHES[@]} bug switches in every run; $flaky caught only sometimes."
echo "Per run: $REPORTS/runs.tsv (seeds, failed tests), logs in $LOGS"
if command -v allure >/dev/null; then
  echo "Allure report per run: $REPORTS/<label>.html"
else
  echo "No HTML reports: allure CLI not found (scoop install allure). Raw results: $REPORTS/results/"
fi
