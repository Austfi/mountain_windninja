# Breckenridge 30-day wind comparison

[Scorecard](https://austfi.github.io/breckenridge-wind/trial.html) · [Public archive](https://github.com/Austfi/mountain_windninja/tree/breck-wind-trial) · [Run history](https://github.com/Austfi/mountain_windninja/actions/workflows/breckenridge-comparison.yml)

## What the experiment tests

Use **All 8 models** to compare the two experiments to HRRR 80 m mass on the 100 m grid. Use **Original 6** to retain the original prospective comparison against HRRR 10 m mass. Each view scores the same eligible station-hours for every model in that view. Negative changes in wind speed mean absolute error (MAE) favor the alternative. Select Peak 6 (CABP6), Peak 8 (CABP8) or Horseshoe Bowl (CAHSB) to inspect each station. All stations weights each available station-hour equally.

| Column in pairs.csv | Input | Method |
|---|---|---|
| mass | HRRR surface file, 10 m U/V | WindNinja mass, original control |
| momentum | Same HRRR 10 m | Existing WindNinja momentum run |
| hrrr80 | HRRR surface file, 80 m U/V | WindNinja mass |
| hrrr80_50 | Same HRRR 80 m components as hrrr80 | WindNinja mass on the 50 m grid |
| hrrr_profile | HRRR 80 m plus matched pressure file | Height-adjusted input, WindNinja mass on the 100 m grid |
| rrfs80 | RRFS 3 km CONUS 2dfld subhourly file, hour-end 80 m U/V | WindNinja mass |
| hrrr | HRRR 10 m | Direct, spatially interpolated |
| nbm | NBM core CONUS 10 m deterministic speed and direction | Direct, interpolated as vector components |

Compare mass to hrrr80 to isolate HRRR input height. Compare hrrr80 to rrfs80 for the source at fixed height. Compare mass to momentum for solver performance under the existing boundary conditions. Momentum uses a domain inlet while mass uses spatial inputs. NBM is a blended reference. An 80 m label describes the forcing height above ground. WindNinja predicts 10 m winds above vegetation. All runs use the same landscape and 10 km interior. The 50 m test samples a 200 by 200 grid. All other WindNinja runs sample 100 by 100 grids at 100 m spacing. For each resolution the station uses its containing cell at the unchanged coordinates. Direct winds are at 10 m above ground. Anemometer heights and exact within-hour sampling are unconfirmed. The experiment compares station predictions and cannot validate every uninstrumented grid cell.

### Height-adjusted HRRR

The profile run uses the same HRRR cycle and lead as its 80 m reference. It reads surface height and geopotential height, U and V on 650, 625 and 600 hPa from the pressure file. At native nodes the lower anchor is HRRR terrain plus 80 m. Replace any pressure sample at or below it with that anchor's height and vector before bilinear reprojection. Interpolate the two components linearly in height toward the local 30 m DEM plus 80 m, retaining the native wind below the anchor and capping at 600 hPa. Geopotential meters approximate geometric meters. The saved provenance includes byte ranges, hashes and fractions held or capped. This is a sensitivity test for terrain representation. It does not measure sensor height or correct a station elevation.

### Reading speed and direction

Choose **All hours** and filter by observed speed, direction or both. Speed groups are below 15 mph, 15 to below 30 mph, and at least 30 mph. Eight 45-degree sectors use the observed true wind-from bearing for speeds of at least 5 mph. North spans [337.5°, 360°) and [0°, 22.5°). Counts below 5 mph or with missing direction can enter speed bins but no sector. Direction MAE and vector RMSE each use common eligible vectors within the selected models. Empty bins have no measured error. Inspect sample counts and distinct storms before interpreting a small difference.

## Prospective sample

1. The [primary job](../../.github/workflows/breckenridge-wind.yml) requests the newest complete six-hour HRRR sequence at minute 17 each hour. The [comparison](../../.github/workflows/breckenridge-comparison.yml) follows primary runs on main and retries at minute 47. Actual execution can lag. For manual recovery run the primary workflow on main, or run the comparison workflow on main if its primary is still fresh.
2. Reuse the primary mass, momentum and HRRR fields. Require the original landscape digest, pinned WindNinja image, correct heights, matching UTC cycle and lead, grid orientation, and a complete set of station samples. Missing RRFS or NBM omits that lead for the entire trial. Never substitute another cycle or height. The main map publishes independently. A missing optional experiment is logged and its forecast remains absent. It does not invalidate the original six. Each experimental model must have samples for all three stations.
3. Push a checked, observation-free issue to the public output branch. Timestamp **after** that push. Only predictions published strictly before the start of the valid hour enter the ledger. The first eligible hour starts a fixed 720-hour window with an exclusive end. Repeated runs cannot replace an accepted forecast. A missing experimental field may be added to an existing cycle before valid time only when the original six predictions match for all sites. Each addition has its own post-publication timestamp and provenance link. The common eight-way release is the later of the two experimental releases. The original start and end never move. Raw solver artifacts may contain extra hours that never enter this sample.
4. Reconcile exact station hours in UTC after the hour closes and a later station fetch is available. Both the [BreckWx checks](STATION_VERIFICATION.md) and a 24-hour zero wind and gust screen apply. Missing values remain missing. Stricter QC also excludes isolated double zeros. A newer correction or explicit QC removal updates the observation. Aging out of a rolling feed preserves the archived result. The experiment allows 36 hours after the window closes for revisions and then freezes on the next refresh.
5. Count once per station and valid hour, choosing the latest complete eligible cycle independently within each comparison before considering observations. A newer six-model issue cannot remove an eligible eight-model hour. Lead-specific views retain separate issues at their actual model lead. The maximum is 2,160 unique station-hours. These samples share terrain and weather. Compare daily differences across several storms and wind directions before changing the default. A small pooled advantage alone cannot establish a reliable winner.

Direction MAE uses the shortest circular angle for observed wind at least 5 mph and all bearings present. Vector RMSE uses common usable vectors. Report speed bias as forecast minus observation. The 30 mph event threshold applies to hourly wind, excluding gusts. Check hits, misses and false alarms together. Observed speed and compass groups describe the cases that occurred and cannot be chosen in advance from known observations.

## Reproduce and audit

The [latest snapshot](https://github.com/Austfi/mountain_windninja/tree/breck-wind-trial) contains the latest issue, the scorecard, the full compressed JSON ledger with GRIB provenance and grid hashes, and four CSVs.

* In pairs.csv filter status to matched. Use selected_experimental=1 for the common eight-model sample and selected=1 for the original six. Both selectors are independent. Check experimental_published_at for the eight-model cutoff and the individual model publication columns for retries.
* daily.csv and daily_experimental.csv report the two samples by Mountain calendar day, including partial first and last dates.
* regimes.csv contains station and aggregate scores for each view, including the joint speed and direction groups. Filter by cohort, site, observed_speed_mph and observed_from. The all rows overlap subgroups. Ignore n=0 when assessing performance.

The trial is separate from the rolling [HRRR verification](https://austfi.github.io/breckenridge-wind/verification.html) and excludes all research replays.

Run from operations/breckenridge with the Python dependencies pinned in the workflow. To check without publishing, use a recently downloaded breckenridge-wind artifact under primary and a new work directory for the generated files.

```sh
python -m unittest test_compare_inputs test_compare_profile test_compare_generate test_compare_score test_compare_ledger test_station_verify
python compare_generate.py --data primary --grids grids --out extra.json
python compare_ledger.py assemble --data primary --extra extra.json --grids grids --out issue.json
python trial_browser.py
```

The generator needs Docker. The live browser check needs Playwright and Chromium. Read-only forecast jobs create issues, and only a main-branch publication job can update the dedicated bot snapshot. The guard checks the branch marker, bot commit and prior revision. Keep the archive in place. Removing it would discard the trial state.
