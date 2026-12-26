# Breckenridge wind verification

The comparison uses three paired model estimates at each forecast hour. WindNinja mass and momentum winds are taken from the same 100 m grid cell nearest each instrument. The HRRR comparison uses the horizontal forcing components interpolated to that cell before either terrain solve. HRRR keeps its original effective resolution. Only one shared HRRR input is allowed per pair.

| Observation feed | Latitude | Longitude | Station elevation |
| --- | --- | --- | --- |
| [Peak 6 · CABP6](https://storage.googleapis.com/breckwx-prod-observations/public/CABP6.json) | 39.4936 | −106.1114 | 12,573 ft |
| [Peak 8 · CABP8](https://storage.googleapis.com/breckwx-prod-observations/public/CABP8.json) | 39.4727 | −106.1025 | 12,998 ft |
| [Horseshoe Bowl · CAHSB](https://storage.googleapis.com/breckwx-prod-observations/public/CAHSB.json) | 39.4753 | −106.0915 | 11,900 ft |

Elevations describe station locations. No anemometer height above snow is established by these feeds. Differences in exposure, sensor height and sampling interval can contribute to errors.

## What counts

[BreckWx](https://github.com/Austfi/breckwx/blob/main/station_observations.py) publishes Vail Resorts observations from Synoptic Data. It groups samples by UTC hour, using the mean wind speed and the speed-weighted mean bearing from available reports. Gusts are used only for the zero-speed quality check. For a model field valid at 16:00 UTC, the script waits for a station snapshot fetched at or after 17:00 UTC, then compares with the station bucket starting at 16:00 UTC. A bucket may contain a single report. Neither the sensor averaging interval nor the number of contributing samples is provided. Exact valid-time matching avoids nearest-hour substitutions.

* **Forecast** requires both solvers to have been published strictly before the valid hour. Record the timestamp immediately after the successful publication of the complete run. A compute completion time or HRRR cycle time cannot establish public availability.
* **Nowcast** covers runs published during the valid hour. Anything released after the hour closed is excluded. These pairs never enter prospective scores.
* **Hindcast** covers explicitly replayed cases. Historical scores are reported separately even when the model output uses an archived operational HRRR file.

The rolling archive keeps 31 days. Each cycle, lead and station uses the earliest release. Aggregate scores use the most recent qualifying cycle per station and valid hour in each category. Lead-specific scores preserve all distinct cycle and lead pairs. A sample is one station-hour. The count is not a count of independent storms.

## Quality and scores

The script checks station identity, position, units, timestamps and the [Synoptic physical limits](https://docs.synopticdata.com/services/mesonet-data-qc) for wind speed and direction. It uses [BreckWx exclusions](https://github.com/Austfi/breckwx/blob/main/station_validation.py) and independently flags at least 24 consecutive hours when both mean wind and gust are exactly zero. A gap breaks the streak. This screen cannot catch every icing event or establish the cause of a zero reading. Missing wind speed never becomes zero. Observations are never carried forward to a different hour. If a feed fails, previous exact matches survive while new pairs wait for data. A station is marked stale after three hours without a usable wind report.

* **Mean absolute error** and **bias** use mph. Positive bias means a model is faster than observed. The count is `n`.
* **Direction MAE** uses the shortest difference between bearings, from 0° to 180°. It requires measured speed of at least 5 mph and usable bearings from all three predictions and the station. The count is `n_direction`.
* **Vector RMSE** is the square root of the mean sum of squared eastward and northward errors in mph². A zero-speed vector needs no bearing. A nonzero wind without a usable bearing drops out of the common vector sample. The count is `n_vector`. Hourly vectors are reconstructed from the scalar mean and reported bearing.

All three alternatives use the same samples within each metric. Unavailable metrics are null. A single storm cannot establish which solver will consistently perform best. Check multiple wind sectors, storm periods and exposure classes before changing the preferred forecast.

## Operating the comparison

Run `python station_verify.py --help` for input options. For each live issue, pass `--mass` and `--momentum` paths to their verified summaries, the actual successful publication timestamp with `--published-at`, the previous full archive with `--prior`, and a new `--out`. The first run needs no prior file. Use `--hindcast` instead of a publication time for replayed cases. Use `--refresh-only` with `--prior` and `--out` to recheck station availability without adding a run. The optional `--compact` scorecard retains all statistics and up to 72 recent pairs per category. Never use the compact file as the full archive. Run the offline tests with `python -m unittest test_station_verify`.

## Station speed experiment

The [live scorecard](https://austfi.github.io/breckenridge-wind/verification.html#calibration) tests a fixed station-specific adjustment to direct HRRR 10 m speed. The test runs alongside the two original WindNinja solvers. It does not change the terrain grids, adjust direction, predict gusts or require RRFS availability. Only forecast leads 1 through 6 are eligible. No data from the eight-model experiment enter this calculation.

For each site, x is the HRRR speed interpolated to its 100 m comparison cell, and y is the observed hourly speed. Both are in mph. The fitted multiplier is (sum of xy + 5400) / (sum of x² + 5400). The two equal penalties shrink the multiplier toward one, equivalent to adding 24 perfect 15 mph forecasts. The input and issued speeds are rounded to 0.01 mph. Multipliers are frozen to six decimals for version hrrr10-cell-speed-v1. Never change a multiplier under an existing version.

### Retrospective check

Training covered November 25 at 04 UTC through December 18 at 04 UTC, 2026, end excluded. A 24-hour gap preceded the seven-day test starting December 19 at 04 UTC. The archive has one forecast per station-hour from 01, 07, 13 and 19 UTC cycles. We retained the archive's usable quality flag. The following results use identical test hours within each row. Historical release times are unknown and the available leads differ from those in live use. These results do not enter the live scorecard.

| Station or group | Training hours | Multiplier | Test hours | Raw HRRR MAE (mph) | Adjusted MAE (mph) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Peak 6 | 183 | 2.034322 | 105 | 18.59 | 9.04 |
| Peak 8 | 502 | 1.834398 | 118 | 18.96 | 8.84 |
| Horseshoe Bowl | 376 | 1.263627 | 161 | 6.20 | 6.61 |
| All stations | 1,061 | by site | 384 | 13.51 | 7.96 |
| Observed under 15 mph | | by site | 139 | 4.56 | 5.69 |
| Observed at least 30 mph | | by site | 171 | 23.11 | 10.68 |

The last two rows are subsets. At 30 mph, raw HRRR missed all 171 observed events. Adjusted HRRR had 101 hits, 70 misses and 11 false alarms in the full sample. Strong winds were common during this single test week. Horseshoe Bowl and light winds had larger average errors after adjustment. The Peak 6 fit predates a prolonged period with both speed and gust reporting zero. Instrument exposure or alignment could have changed. Follow all three sites across independent storms before considering any operational change.

To reproduce these estimates with an authorized copy of the 31-day archive, run `python fit_speed_trial.py ARCHIVE_DIRECTORY`. The script uses the 100 m cell samples in hrrr/hrrr_points.csv and the quality flags, time split and observations in base/training.csv. It prints aggregates and never updates the live coefficients.

### Live test

Each verified run creates an [observation-free station issue](https://github.com/Austfi/mountain_windninja/blob/breck-wind-data/files/speed_trial.json) before publication. The same push releases the two grids and that file. The reader verifies the issued values against the forecast, uses the post-push time and never fills older records that lack an issue. Unavailable experimental data leave the original comparisons intact. The [rolling verification archive](https://github.com/Austfi/mountain_windninja/blob/breck-wind-verification/verification.json) keeps the individual trial predictions. Reissues keep the first publication for the cycle and lead. All four estimates use the latest eligible experimental cycle per station-hour in the last 31 days and the original observation checks. Missing values remain missing. The alert below 24 matches is a display reminder. It does not establish a threshold for statistical significance.
