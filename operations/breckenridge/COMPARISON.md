# Breckenridge 30-day wind comparison

[Scorecard](https://austfi.github.io/breckenridge-wind/trial.html) · [Public archive](https://github.com/Austfi/mountain_windninja/tree/breck-wind-trial) · [Run history](https://github.com/Austfi/mountain_windninja/actions/workflows/breckenridge-comparison.yml)

## What the experiment tests

The main outcome is the change in wind speed mean absolute error (MAE) relative to the existing HRRR 10 m mass forecast. Negative changes favor the alternative. Use the same eligible hours for every model. Inspect results at Peak 6 (CABP6), Peak 8 (CABP8) and Horseshoe Bowl (CAHSB) individually. The pooled result weights each available station-hour equally. A station with outages contributes fewer hours.

| Column in pairs.csv | Input | Method |
|---|---|---|
| mass | HRRR surface file, 10 m U/V | WindNinja mass, control |
| momentum | Same HRRR 10 m | Existing WindNinja momentum run |
| hrrr80 | HRRR surface file, 80 m U/V | WindNinja mass |
| rrfs80 | RRFS 3 km CONUS 2dfld subhourly file, hour-end 80 m U/V | WindNinja mass |
| hrrr | HRRR 10 m | Direct, spatially interpolated |
| nbm | NBM core CONUS 10 m deterministic speed and direction | Direct, interpolated as vector components |

Compare mass to hrrr80 to isolate HRRR input height. Compare hrrr80 to rrfs80 for the source at fixed height. Compare mass to momentum for solver performance under the existing boundary conditions. Momentum uses a domain inlet while mass uses spatial inputs. NBM is a blended reference. An 80 m label describes the forcing height above ground. All WindNinja predictions use the same 100 m grid and nominal 10 m height above vegetation. Direct winds are at 10 m above ground. Anemometer heights and exact within-hour sampling are unconfirmed. The experiment compares station predictions and cannot validate every uninstrumented grid cell.

## Prospective sample

1. The [primary job](../../.github/workflows/breckenridge-wind.yml) requests the newest complete six-hour HRRR sequence at minute 17 each hour. The [comparison](../../.github/workflows/breckenridge-comparison.yml) follows primary runs on main and retries at minute 47. Actual execution can lag. For manual recovery run the primary workflow on main, or run the comparison workflow on main if its primary is still fresh.
2. Reuse the primary mass, momentum and HRRR fields. Require the original landscape digest, pinned WindNinja image, correct heights, matching UTC cycle and lead, grid orientation, and a complete set of station samples. Missing RRFS or NBM omits that lead for the entire trial. Never substitute another cycle or height. The main map publishes independently.
3. Push a checked, observation-free issue to the public output branch. Timestamp **after** that push. Only predictions published strictly before the start of the valid hour enter the ledger. The first eligible hour starts a fixed 720-hour window with an exclusive end. Repeated runs cannot replace an accepted forecast. Raw solver artifacts may contain extra hours that never enter this sample.
4. Reconcile exact station hours in UTC after the hour closes and a later station fetch is available. Both the [BreckWx checks](STATION_VERIFICATION.md) and a 24-hour zero wind and gust screen apply. Missing values remain missing. Stricter QC also excludes isolated double zeros. A newer correction or explicit QC removal updates the observation. Aging out of a rolling feed preserves the archived result. The experiment allows 36 hours after the window closes for revisions and then freezes on the next refresh.
5. Count once per station and valid hour, choosing the latest eligible cycle before considering observations. Lead-specific views retain separate issues at their actual model lead. The maximum is 2,160 unique station-hours. These samples share terrain and weather. Compare daily differences across several storms and wind directions before changing the default. A small pooled advantage alone cannot establish a reliable winner.

Direction MAE uses the shortest circular angle for observed wind at least 5 mph and all bearings present. Vector RMSE uses common usable vectors. Report speed bias as forecast minus observation. The 30 mph event threshold applies to hourly wind, excluding gusts. Check hits, misses and false alarms together. Observed speed and compass groups describe the cases that occurred and cannot be chosen in advance from known observations.

## Reproduce and audit

The [latest snapshot](https://github.com/Austfi/mountain_windninja/tree/breck-wind-trial) contains the latest issue, the scorecard, the full compressed JSON ledger with GRIB provenance and grid hashes, and two CSVs. Use selected=1 and status=matched in pairs.csv for the primary speed comparison. daily.csv uses Mountain calendar days and can include partial first and last dates. Discard rows with n=0 when calculating daily performance. The trial is separate from the rolling [HRRR verification](https://austfi.github.io/breckenridge-wind/verification.html) and excludes all research replays.

Run from operations/breckenridge with the Python dependencies pinned in the workflow. To check without publishing, use a recently downloaded breckenridge-wind artifact under primary and a new work directory for the generated files.

```sh
python -m unittest test_compare_inputs test_compare_generate test_compare_score test_compare_ledger test_station_verify
python compare_generate.py --data primary --grids grids --out extra.json
python compare_ledger.py assemble --data primary --extra extra.json --grids grids --out issue.json
python trial_browser.py
```

The generator needs Docker. The live browser check needs Playwright and Chromium. Read-only forecast jobs create issues, and only a main-branch publication job can update the dedicated bot snapshot. The guard checks the branch marker, bot commit and prior revision. Keep the archive in place. Removing it would discard the trial state.
