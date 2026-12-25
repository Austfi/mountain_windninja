#!/usr/bin/env bash
# The archive is separate so station outages cannot hold up verified forecasts.
set -euo pipefail
dst=refs/heads/breck-wind-verification
old=$(git ls-remote --refs origin "$dst" | cut -f1)
prior=operations/breckenridge/history.json
if [[ -n "$old" ]]; then
  git fetch -q --no-tags --depth=1 origin "$dst"
  [[ "$(git rev-parse FETCH_HEAD)" == "$old" ]]
  [[ "$(git show -s --format=%ae "$old")" == '41898282+github-actions[bot]@users.noreply.github.com' ]]
  [[ "$(git show -s --format=%s "$old")" == 'Breckenridge verification '* ]]
  [[ "$(git show "$old":.windninja-output)" == 'breck-verification-v1' ]]
  if git cat-file -p "$old" | grep -q '^parent '; then exit 1; fi
  prior="$RUNNER_TEMP/prior-scores.json"
  git show "$old":verification.json > "$prior"
fi
python3 operations/breckenridge/station_verify.py \
  --mass forecast-data/summary.json --momentum forecast-data/momentum/summary.json \
  --published-at "$(cat forecast-data/published_at_utc.txt)" --prior "$prior" \
  --out station-data/verification.json --compact station-data/scorecard.json
jq -e '.pairs | length > 0' station-data/verification.json
echo 'breck-verification-v1' > station-data/.windninja-output
export GIT_INDEX_FILE="$RUNNER_TEMP/scores-index-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
git read-tree --empty
git add --force -- station-data/{.windninja-output,verification.json,scorecard.json}
tree=$(git write-tree --prefix=station-data/)
git config user.name 'github-actions[bot]'
git config user.email '41898282+github-actions[bot]@users.noreply.github.com'
snapshot=$(git commit-tree "$tree" -m "Breckenridge verification $(jq -er .generated_utc station-data/scorecard.json) (run $GITHUB_RUN_ID)")
git push --force-with-lease="$dst:$old" origin "$snapshot:$dst"
echo "Verified station archive $snapshot" | tee -a "$GITHUB_STEP_SUMMARY"
