#!/usr/bin/env bash
# Output-only branch. Never rewrite source branches or somebody else's history.
set -euo pipefail
dst=refs/heads/breck-wind-data
old=$(git ls-remote --refs origin "$dst" | cut -f1)
args=(forecast-data)
if [[ -n "$old" ]]; then
  git fetch -q --no-tags --depth=1 origin "$dst"
  [[ "$(git rev-parse FETCH_HEAD)" == "$old" ]] || exit 1
  # Only a single machine-created snapshot is eligible for replacement.
  [[ "$(git show -s --format=%ae "$old")" == '41898282+github-actions[bot]@users.noreply.github.com' ]]
  [[ "$(git show -s --format=%s "$old")" == 'Breckenridge WindNinja data '* ]]
  [[ "$(git show "$old":.windninja-output)" == "breckenridge-v1" ]]
  if git cat-file -p "$old" | grep -q '^parent '; then exit 1; fi
  git show "$old":latest.json > "$RUNNER_TEMP/prior-wind.json"
  args+=("$RUNNER_TEMP/prior-wind.json")
fi
test -s forecast-data/files/landscape.tif
python3 operations/breckenridge/verify_breck.py "${args[@]}"
cycle=$(jq -er .cycle forecast-data/summary.json)
[[ "$(jq -er .workflow_run forecast-data/files/provenance.json)" == "$GITHUB_RUN_ID" ]]
echo "breckenridge-v1" > forecast-data/.windninja-output
# A separate, new index holds only generated data. Historical runs are Actions artifacts.
export GIT_INDEX_FILE="$RUNNER_TEMP/wind-index-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
git read-tree --empty
git add --force -- forecast-data/.windninja-output forecast-data/latest.json forecast-data/summary.json forecast-data/files forecast-data/momentum
tree=$(git write-tree --prefix=forecast-data/)
git config user.name 'github-actions[bot]'
git config user.email '41898282+github-actions[bot]@users.noreply.github.com'
snapshot=$(git commit-tree "$tree" -m "Breckenridge WindNinja data $cycle (run $GITHUB_RUN_ID)")
# Compare and swap the entire verified run. If another writer won, do not change its result.
git push --force-with-lease="$dst:$old" origin "$snapshot:$dst"
date -u +%FT%TZ > forecast-data/published_at_utc.txt
echo "Published $snapshot for $cycle" | tee -a "$GITHUB_STEP_SUMMARY"
