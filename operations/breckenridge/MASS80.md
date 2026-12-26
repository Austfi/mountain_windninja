# HRRR 80 m station corrections

[Compare the forecasts](https://austfi.github.io/breckenridge-wind/verification.html#mass80) at Peak 6, Peak 8 and Horseshoe Bowl. Each pair starts from the same 100 m WindNinja mass cell. HRRR winds at 80 m above ground drive the solve. The output height is 10 m above vegetation. The experiment changes only the station estimates. It leaves the published map, direct HRRR speed experiment and multi-model trial intact.

## What changes at each station

Version `mass80-station-v1` freezes the following choices.

1. Use the modeled direction the wind comes **from**, in degrees true. For each station and 45° sector, compute the median observed minus modeled speed in mph. Multiply it by *n* / (*n* + 24), where *n* is that sector's training count, and limit the offset to ±8 mph. An empty sector has zero offset. Interpolate between adjacent centers, including across north. Taper the result linearly below 10 mph. Skip the offset for a missing bearing or speed below 1 mph. [Frozen coefficients and counts](mass80_coefficients.json) use only training observations.
2. Read the [BreckWx station feeds](STATION_VERIFICATION.md) before publication. Use the newest three qualifying closed hours that began in the last four hours. The newest must have begun less than three hours ago. Require a valid speed and gust, a nonzero gust at least as large as the mean, and no station quality exclusion. Reject future feeds and incomplete hours. If no hour qualifies, keep the sector estimate.
3. Average the most recent speed and the median of the qualifying speeds. Limit the difference from the sector estimate to ±20 mph. Add that difference times a weight of 0.60 × 2^(−*t*/3), where *t* is the time in hours from the latest input hour's end to the forecast valid time. The website shows this weight before the limit on the speed difference. The weight halves every three hours.
4. At Peak 8 and Horseshoe Bowl, allow a turn toward the circular midpoint of the last two usable bearings. Require both reported speeds, the unadjusted speed and adjusted speed to reach 5 mph. Bearings must agree within 45° and their midpoint must lie within 90° of the forecast. Turn through half the speed weight times the shortest signed angle. Peak 6 retains the model bearing because pre-gap station directions were flagged for alignment review. Suppress the adjusted bearing below 1 mph. A missing raw bearing stays missing.

These limits are experimental choices. The station exposure and sensor heights are uncertain. The method predicts hourly mean wind, not gusts. It can lag an abrupt change in flow.

## How the live test works

The primary workflow runs the 80 m solve independently of RRFS and NBM, checks the saved grid cells, and freezes the raw and corrected station estimates together. [The issue file](https://github.com/Austfi/mountain_windninja/blob/breck-wind-data/files/mass80.json) includes the input hours, forecast cycle, grid checksums, station cells and workflow run. A source failure can leave a gap. The existing map can still update.

The verification job checks the issued values against those frozen inputs. It admits only leads 1–6 **published before the valid hour** using the actual successful data push time. Missing issues stay missing. The first release for a station, cycle and lead is retained. Overall scores use the newest eligible cycle per station and valid hour. Lead scores use one issue per station, valid hour and lead, so lead counts can overlap. The most recent 90 selected station-hours are in the [compact report](https://github.com/Austfi/mountain_windninja/blob/breck-wind-verification/scorecard.json). The [31-day archive](https://github.com/Austfi/mountain_windninja/blob/breck-wind-verification/verification.json) retains the full paired history and issue records under `mass80_archive`.

An observation belongs to the UTC hour beginning at the forecast valid time. Scores wait for this hour to close. Both arms use the same verified observations and wind quality checks. Missing reports can arrive later. Rejected hours are excluded from both arms. Forecasts never change after issue.

Speed MAE averages absolute errors. Positive bias means too windy. Direction MAE uses the shortest angle when the observation reaches 5 mph and both model bearings exist. Vector RMSE uses the horizontal vector difference in mph. Event counts use 30 mph hourly mean wind. The observed 30+ subset is useful for speed error, but select all hours to see false alarms.

## Retrospective check

The 31-day Breckenridge replay contains 2,232 station-hours. The training interval began November 25, 2026 at 04 UTC and ended December 18 at 04 UTC, with 1,060 usable forecast bearings. After a one-day gap, the seven-day holdout ended December 26 at 04 UTC. All endpoints are exclusive at the end. Replay issue was assumed to be 90 minutes after initialization and observation availability 15 minutes after hour close. This excludes lead 1. Earlier closed hours from the test period are valid recent inputs. No holdout outcomes were used to fit offsets.

| Speed MAE in mph | Hours | Raw | Sector only | Sector and recent observations |
| --- | ---: | ---: | ---: | ---: |
| Peak 6 | 87 | 6.49 | 6.01 | 4.85 |
| Peak 8 | 99 | 6.89 | 6.42 | 5.72 |
| Horseshoe Bowl | 140 | 6.96 | 6.56 | 5.33 |
| Pooled | 326 | 6.81 | 6.37 | 5.32 |
| Observed 30+ mph | 143 | 8.40 | 7.96 | 6.63 |

Recent input was available for 322 of 326 forecasts. In this replay, 30 mph misses fell from 24 to 14 and false alarms from 16 to 11. Direction MAE fell from 37.43° to 35.83° on 312 hours. At Horseshoe Bowl the adjusted direction error was still 50.61°. These results cover one week of correlated weather with assumed delays. They never enter live scores.

From this directory, run the following against the original local archive containing `base/training.csv` and `replay/replay.csv`. The replay checks each forecast, valid hour, speed, bearing and split. The test suite uses offline fixtures.

```sh
python fit_mass80.py "$ARCHIVE" | cmp - mass80_coefficients.json
python backtest_mass80.py "$ARCHIVE"
python -m unittest test_mass80_source test_mass80_trial test_backtest_mass80 test_mass80_view
```
