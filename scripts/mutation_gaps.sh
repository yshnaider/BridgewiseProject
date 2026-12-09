#!/usr/bin/env bash
# Mutation gap hunter: run the mutation check several times per switch, then have Claude Code
# explain each switch the suite misses or catches only sometimes, with test ideas in plain
# words (instructions: scripts/mutation_gaps_prompt.md). Claude gets read-only tools
# (Read, Grep, Glob): it never writes tests or changes files.
#
# Writes reports/mutation/gaps.md (plus everything scripts/mutation.sh writes).
# Exit code: 1 if the mutation check itself fails (e.g. the baseline is red), else 0.
#
# Needs the claude CLI (npm install -g @anthropic-ai/claude-code), signed in. In CI, one of:
# - CLAUDE_CODE_OAUTH_TOKEN: from `claude setup-token`; uses your Claude subscription (no extra cost);
# - ANTHROPIC_API_KEY: Claude API key, billed per use in the Claude Console.
# Config: MUTATION_REPEATS (default 3), GAPS_MODEL (default claude-opus-5-5),
# GAPS_BUDGET_USD (default 5: the most one analysis may spend), CLAUDE (default: claude).
set -uo pipefail

cd "$(dirname "$0")/.." || exit 1
REPORTS=reports/mutation
GAPS=$REPORTS/gaps.md
export MUTATION_REPEATS="${MUTATION_REPEATS:-3}"
MODEL="${GAPS_MODEL:-claude-opus-5-5}"
BUDGET="${GAPS_BUDGET_USD:-5}"
CLAUDE="${CLAUDE:-claude}"

bash scripts/mutation.sh || { echo "mutation check failed: no gap analysis"; exit 1; }
echo

# Switches not caught in every run.
gaps=$(awk -F'\t' 'NR > 1 && $3 != "red (caught)" {print $1 " (" $3 ")"}' "$REPORTS/switches.tsv")

skip() {  # skip <reason>: write a gaps.md that says why there is no analysis
  { echo "# Mutation gaps"; echo; echo "$1"; echo; echo "Not caught in every run:"; echo "$gaps" | sed 's/^/- /'; } > "$GAPS"
  echo "$1"
  exit 0
}

if [ -z "$gaps" ]; then
  printf '# Mutation gaps\n\nEvery bug switch was caught in all %s runs. Nothing to analyse.\n' "$MUTATION_REPEATS" > "$GAPS"
  cat "$GAPS"
  exit 0
fi
if ! command -v "$CLAUDE" >/dev/null; then
  skip "No analysis: the claude CLI was not found (npm install -g @anthropic-ai/claude-code)."
fi
# CI passes both secrets; an unset one arrives as "". Drop empty ones so the CLI only sees a real one.
[ -n "${ANTHROPIC_API_KEY:-}" ] || unset ANTHROPIC_API_KEY
[ -n "${CLAUDE_CODE_OAUTH_TOKEN:-}" ] || unset CLAUDE_CODE_OAUTH_TOKEN
if [ "${CI:-}" = true ] && [ -z "${ANTHROPIC_API_KEY:-}${CLAUDE_CODE_OAUTH_TOKEN:-}" ]; then
  skip "No analysis: no Claude credentials. Add the repository secret CLAUDE_CODE_OAUTH_TOKEN (from \`claude setup-token\`, uses your Claude subscription) or ANTHROPIC_API_KEY (Claude API, billed per use): Settings -> Secrets and variables -> Actions."
fi

echo "Asking Claude ($MODEL, budget \$$BUDGET) about:"; echo "$gaps" | sed 's/^/  /'
if "$CLAUDE" -p "$(cat scripts/mutation_gaps_prompt.md)" \
    --model "$MODEL" \
    --tools "Read,Grep,Glob" \
    --max-budget-usd "$BUDGET" \
    --no-session-persistence \
    --output-format text > "$GAPS.tmp" 2> "$REPORTS/claude.err"; then
  mv "$GAPS.tmp" "$GAPS"
  echo "Gap analysis: $GAPS"
else
  echo "Claude failed (exit $?):"; cat "$REPORTS/claude.err" "$GAPS.tmp" 2>/dev/null | tail -20
  skip "No analysis: the claude CLI failed; see $REPORTS/claude.err."
fi
