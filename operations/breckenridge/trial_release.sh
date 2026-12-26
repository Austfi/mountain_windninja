#!/usr/bin/env bash
# Read and replace ONLY the single bot-owned experiment snapshot.
set -euo pipefail
dst=refs/heads/breck-wind-trial
old=$(git ls-remote --refs origin "$dst" | cut -f1)
bot='41898282+github-actions[bot]@users.noreply.github.com'
ledger=operations/breckenridge/compare_ledger.py
prior=()
if [[ -n "$old" ]]; then
  git fetch -q --no-tags --depth=1 origin "$dst"
  [[ "$(git rev-parse FETCH_HEAD)" == "$old" ]]
  [[ "$(git show -s --format=%ae "$old")" == "$bot" ]]
  [[ "$(git show -s --format=%s "$old")" == 'Breckenridge trial '* ]]
  [[ "$(git show "$old":.windninja-output)" == 'breck-trial-v1' ]]
  if git cat-file -p "$old" | grep -q "^parent "; then exit 1; fi
  if git cat-file -e "$old":ledger.json.gz 2>/dev/null; then
    git show "$old":ledger.json.gz > "$RUNNER_TEMP/prior.gz"
    prior=(--prior "$RUNNER_TEMP/prior.gz")
  else
    # Only an interrupted initial publication may lack a ledger.
    [[ "$(git ls-tree --name-only "$old")" == $'.windninja-output\nissue.json' ]]
  fi
fi
if [[ "$1" == plan ]]; then
  mode=$(python3 "$ledger" plan --data primary "${prior[@]}")
  echo "mode=$mode" | tee -a "$GITHUB_OUTPUT"
  echo "base=$old" >> "$GITHUB_OUTPUT"
  exit 0
fi
[[ "$1" == publish && "$old" == "$TRIAL_BASE" ]]
[[ "$TRIAL_MODE" =~ ^(solve|unchanged|refresh|unavailable)$ ]]
mkdir station-data
echo breck-trial-v1 > station-data/.windninja-output
export GIT_INDEX_FILE="$RUNNER_TEMP/trial-index-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
git config user.name 'github-actions[bot]'
git config user.email "$bot"
snapshot() {
  local tree commit
  git read-tree --empty
  git add --force -- station-data/
  tree=$(git write-tree --prefix=station-data/)
  commit=$(git commit-tree "$tree" -m "Breckenridge trial $1 (run $GITHUB_RUN_ID)")
  git push --force-with-lease="$dst:$old" origin "$commit:$dst"
  old="$commit"
}
if (( ${#prior[@]} )); then
  for name in issue.json ledger.json.gz scorecard.json pairs.csv daily.csv; do
    git show "$old:$name" > "station-data/$name"
  done
  # Legacy snapshots from the first hours of the original trial lack these.
  for name in regimes.csv daily_experimental.csv; do
    if git cat-file -e "$old:$name" 2>/dev/null; then
      git show "$old:$name" > "station-data/$name"
    fi
  done
fi
if [[ "$TRIAL_MODE" == solve ]]; then
  jq -e --arg run "$GITHUB_RUN_ID" '.experiment_run == $run and (.pairs|length) > 0' issue.json
  cp issue.json station-data/
  # Keep the prior scorecard available until the new one is fully built.
  snapshot forecast
  published=$(date -u +%FT%TZ)
  echo "Issued $old at $published" | tee -a "$GITHUB_STEP_SUMMARY"
  args=(--issue issue.json --published-at "$published")
else
  if (( ! ${#prior[@]} )); then
    echo 'No prior comparison. Awaiting a complete forecast.' | tee -a "$GITHUB_STEP_SUMMARY"
    exit 0
  fi
  args=(--status "$TRIAL_MODE")
fi
python3 "$ledger" report "${prior[@]}" "${args[@]}" --out station-data
jq -e '.coverage.issued > 0 and .coverage.expected == 2160' station-data/scorecard.json
jq -e '.experimental_coverage.issued <= .coverage.issued and
       .scores.experimental.all.overall.n <= .experimental_coverage.issued and
       (.scores.experimental.all.overall.models|length) == 8' station-data/scorecard.json
jq '{arm_coverage,experimental_coverage,experiment_gaps,matched:.scores.experimental.all.overall.n}' station-data/scorecard.json
snapshot verification
echo "Posted comparison $old" | tee -a "$GITHUB_STEP_SUMMARY"
