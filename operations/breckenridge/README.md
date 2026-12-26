# Breckenridge mountain wind

[Open the interactive map](https://austfi.github.io/breckenridge-wind/) · [3D particles](https://austfi.github.io/breckenridge-wind/particles/) · [Station verification](https://austfi.github.io/breckenridge-wind/verification.html) · [30-day wind comparison](COMPARISON.md) · [Current data](https://github.com/Austfi/mountain_windninja/tree/breck-wind-data) · [Run history](https://github.com/Austfi/mountain_windninja/actions/workflows/breckenridge-wind.yml)

The hourly job selects the newest single NOAA HRRR cycle for which all six required CONUS surface forecast files are available. It checks the initialization and valid times in both the index and GRIB messages. Depending on availability, the first timestamp may be the current hour or the next hour. The page shows Mountain time and the actual HRRR lead. The job requests updates at minutes 17 and 43 UTC. Scheduled runs skip the solve when a verified six-hour run was generated less than 45 minutes ago, is based on a cycle under two hours old and still has at least three hours of coverage. A failed freshness lookup requests a new run. Push and manual runs always solve. GitHub can delay or drop either scheduled run.

The model table below the map follows the selected hour. Tap a station name to inspect its instrument cell. The three columns show forecast speed and wind-from direction. The table requires both solver summaries to match the displayed run. The station verification page flags aging reports and small samples, and includes a [separate station speed experiment](STATION_VERIFICATION.md#station-speed-experiment).

## Model

This forecast uses the [4.0.0 stable release](https://github.com/firelab/windninja/releases/tag/4.0.0) built from commit f1ec520882ae50a08e5a3b251311aa7314e12443. The [CLI base](../windninja-4/Dockerfile) underlies the [OpenFOAM 11 build](../windninja-4-foam/Dockerfile) with the [Breckenridge wall extension](../windninja-4-spatial). This is a modified build. The extension uses a local roughness length at each ground face during the momentum solve. The forecast checks the image digest and the binary version, and includes them in every run’s provenance. To upgrade again, build the candidate with the WindNinja image workflow, pin its digest and release metadata in verify_breck.py and the generator, then confirm a full six-hour test before merging.

* USGS 3DEP terrain, projected to UTM 13N on a 30 m grid. The default source is the n40w107 one-arcsecond tile. The fallback is the one-third-arcsecond tile.
* NOAA HRRR 10 m U/V, bilinear interpolation of components and a grid-orientation check before converting to local directions. Six pairs of WindNinja mass-conservation and momentum solves on the same 14.4 km domain. The mass solver uses the spatial wind input. Momentum reduces each input to an inlet wind and keeps domain-mean inlet roughness. These boundary conditions differ even though the source file is identical. The viewer uses the interior 10 km square with 100 m cells.
* [LANDFIRE 2025 canopy height, cover and surface fuel](LANDSCAPE.md) determine roughness on the 30 m grid. The requested 10 m wind height is relative to vegetation in the canopy profile. HRRR reports 10 m above ground. Neither solver includes gusts, snow burial or diurnal slope heating. Treat the maps as experimental.
* ASCII grid speed is in mph and direction is meteorological degrees from true north. Published components are earth-relative east and north in m/s. The browser converts to mph and draws arrows downwind. The point table reports direction from.
* Embedded generation metadata, grid filenames and hashes link each forecast to the input files. The point values in summary.json sample the modeled cells at GNIS summits and reference station coordinates. They are not observations.

## Particle view

The optional 3D view uses the existing WindOverlay in [the app fork](https://github.com/Austfi/mountain-windninja-app/tree/feat/breckenridge-live-particles). Both views read the same six-hour data and accept ?solver=momentum. Mass is the default. The viewer regrids the interior onto a latitude/longitude grid, keeps the terrain and color raster north-first and loads the particle texture south-first. This displays horizontal wind on a single elevated plane. The 2D view gives the source cell values.

To reproduce, run `npm ci` and `npx vite build --config vite.breck.config.ts --mode demo` inside the fork's frontend directory on Node 22. The build outputs dist-breck with local Cesium assets. Test it with the fork’s qa/particles_test.py and pass a locally served URL. Deploy the tested static directory under breckenridge-wind/particles/. The original Berthoud demo is separate.

## Compare forecasts

The [paired station trial](https://austfi.github.io/breckenridge-wind/verification.html#mass80) compares unadjusted HRRR 80 m driven WindNinja mass forecasts with [direction and recent-observation corrections](MASS80.md) at the same three stations. It runs on the primary schedule and preserves both predictions before verification.

Each published main-branch forecast saves a compact paired-station-forecasts artifact for 45 days. For each valid hour in summary.json, compare station_locations (WindNinja) and hrrr_at_same_cells (input HRRR) for CABP6, CABP8 and CAHSB. Both sample the same projected 100 m cell center nearest each station. The HRRR baseline interpolates the forcing vectors before the terrain solve. The input model retains its original effective resolution. Direction is omitted below 1 mph. Provenance retains the earth-relative HRRR vectors in m/s and the source cycle, lead and revision.

The [30-day comparison](https://austfi.github.io/breckenridge-wind/trial.html) tests HRRR 80 m mass at 50 m and 100 m spacing and a terrain-height HRRR profile alongside the original forecasts. Compare errors at Peak 6, Peak 8 and Horseshoe Bowl by observed wind speed and direction. See the [trial methods and downloads](COMPARISON.md) for paired dates and coverage.

The [station comparison](STATION_VERIFICATION.md) stores 31 days of observations and model estimates in [the verification branch](https://github.com/Austfi/mountain_windninja/tree/breck-wind-verification). After the paired data push, release.sh records published_at_utc.txt for the issue cutoff. The next step reconciles all closed hours. A missed observation can be filled on the next refresh. Only forecasts published before the valid hour enter prospective scores.

On initial publication, history.json provides unscored predictions from [four six-hour replays](https://github.com/Austfi/mountain_windninja/actions/runs/51863365608) starting December 23 at 07, 13 and 19 UTC and December 24 at 01 UTC in 2026. Verification independently retrieves observations. These cases remain labeled hindcast and age out like other entries.

## Operate and recover

Use the **Breckenridge WindNinja** workflow on main to run manually. Disable this one workflow to pause updates. The model job can only read repository contents. A separate publishing job checks the data again, compares its times with the previous run and updates breck-wind-data. After publication the verification step replaces breck-wind-verification with the updated rolling archive and a compact public scorecard.

Both output branches contain one machine-created snapshot. The station branch holds the rolling archive, so recover its prior data before restarting it after any loss. Do not place source code or manual edits there. The publisher validates the existing commit and uses a compare-and-swap operation to replace it without continuously growing Git history. The complete archived output from each successful solve remains in the workflow artifacts for three days. The first verification after the station speed experiment starts and the first verification in each new UTC week also save the full public 31-day verification file as a weekly-station-verification artifact with 90-day retention. These checkpoints overlap. Keep the newest revision of each station, cycle and lead within a forecast type when combining them. This preserves verification pairs only where the forecast job ran. It cannot recover unissued hours or replace a continuous station archive. If a solve or check fails the previous data remains in place. The page checks for data every five minutes, marks the model stale after four hours and expires the product at the final valid time. Re-run against current NOAA inputs after a failure. Never promote replay files.

## Test locally

Use Python 3.12 and Docker on Linux x86-64. From this directory with a new destination, run the following.

```sh
python -m pip install numpy==2.2.6 rasterio==1.4.3 pyproj==3.7.1 requests==2.32.5
python generate.py --out /tmp/breck-current
python verify_breck.py /tmp/breck-current
python -m pip install playwright==1.55.0
python -m playwright install chromium --only-shell
python station_verify.py --refresh-only --prior history.json --out /tmp/check.json --compact /tmp/breck-current/scorecard.json
python viewer_test.py viewer --data /tmp/breck-current
python viewer_test.py https://austfi.github.io/breckenridge-wind/
```

For historical experiments use --cycle YYYYMMDDHH --first-lead 1 --hours 6 --replay with a different output directory. The live verifier rejects replays. The independent UI test checks real map data, phone and desktop layouts, times, stepping and wind direction. Viewer changes need to be copied from viewer/ to breckenridge-wind/ in Austfi/austfi.github.io. Model refreshes do not require a site rebuild.
