# Breckenridge mountain wind

[Open the interactive map](https://austfi.github.io/breckenridge-wind/) · [3D particles](https://austfi.github.io/breckenridge-wind/particles/) · [Current data](https://github.com/Austfi/mountain_windninja/tree/breck-wind-data) · [Run history](https://github.com/Austfi/mountain_windninja/actions/workflows/breckenridge-wind.yml)

The hourly job selects the newest single NOAA HRRR cycle for which all six required CONUS surface forecast files are available. It checks the initialization and valid times in both the index and GRIB messages. Depending on availability, the first timestamp may be the current hour or the next hour. The page shows Mountain time and the actual HRRR lead. The job requests an update at minute 17 UTC each hour. GitHub may delay a scheduled run.

## Model

This forecast uses the [4.0.0 stable release](https://github.com/firelab/windninja/releases/tag/4.0.0) built from commit f1ec520882ae50a08e5a3b251311aa7314e12443. The [dedicated CLI image](../windninja-4/Dockerfile) is separate from the legacy Herbie and OpenFOAM research environment. The forecast checks the image digest and the binary version, and includes them in every run’s provenance. To upgrade again, build the candidate with the WindNinja image workflow, pin its digest and release metadata in both generate.py and verify_breck.py, then confirm a full six-hour test before merging.

* USGS 3DEP terrain, projected to UTM 13N on a 30 m grid. The default source is the n40w107 one-arcsecond tile. The fallback is the one-third-arcsecond tile.
* NOAA HRRR 10 m U/V, bilinear interpolation of components and a grid-orientation check before converting to local directions. Six separate gridded WindNinja mass-conservation solves on the same 14.4 km domain. The viewer uses the interior 10 km square with 100 m cells.
* Uniform tree roughness, diurnal winds disabled. This simplification can bias exposed alpine terrain. The product is experimental, especially in complex lee flow. The maps show model wind at 10 m AGL, without gusts. No station skill claim is made.
* ASCII grid speed is in mph and direction is meteorological degrees from true north. Published components are earth-relative east and north in m/s. The browser converts to mph and draws arrows downwind. The point table reports direction from.
* Embedded generation metadata, grid filenames and hashes link each forecast to the input files. The point values in summary.json sample the modeled cells at GNIS summits and reference station coordinates. They are not observations.

## Particle view

The optional 3D view uses the existing WindOverlay in [the app fork](https://github.com/Austfi/mountain-windninja-app/tree/feat/breckenridge-live-particles). The six-hour JSON comes from the same branch as the 2D forecast. The viewer regrids the interior onto a latitude/longitude grid, keeps the terrain and color raster north-first and loads the particle texture south-first. This displays horizontal wind on a single elevated plane. The 2D view gives the source cell values.

To reproduce, run `npm ci` and `npx vite build --config vite.breck.config.ts --mode demo` inside the fork's frontend directory on Node 22. The build outputs dist-breck with local Cesium assets. Test it with the fork’s qa/particles_test.py and pass a locally served URL. Deploy the tested static directory under breckenridge-wind/particles/. The original Berthoud demo is separate.

## Compare forecasts

Each published main-branch forecast saves a compact paired-station-forecasts artifact for 45 days. For each valid hour in summary.json, compare station_locations (WindNinja) and hrrr_at_same_cells (input HRRR) for CABP6, CABP8 and CAHSB. Both sample the same projected 100 m cell center nearest each station. The HRRR baseline interpolates the forcing vectors before the terrain solve. The input model retains its original effective resolution. Direction is omitted below 1 mph. Provenance retains the earth-relative HRRR vectors in m/s and the source cycle, lead and revision.

For later verification, keep the first successful public issue for each cycle and lead, require publication before valid time and match to quality-controlled observations with documented sensor height and averaging period. Use published_at_utc.txt in the paired archive for the issue cutoff. Current and past hours that were already valid at release are ineligible as prospective forecasts.

## Operate and recover

Use the **Breckenridge WindNinja** workflow on main to run manually. Disable this one workflow to pause updates. The model job can only read repository contents. A separate publishing job checks the data again, compares its times with the previous run and updates only the dedicated machine-generated breck-wind-data branch.

This branch is a disposable current snapshot. Do not place source code or manual edits there. The publisher validates the existing commit and uses a compare-and-swap operation to replace it without continuously growing Git history. The complete archived output from each successful solve remains in the workflow artifacts for three days. If a solve or check fails the previous data remains in place. The page checks for data every five minutes, marks the model stale after four hours and expires the product at the final valid time. Re-run against current NOAA inputs after a failure. Never promote replay files.

## Test locally

Use Python 3.12 and Docker on Linux x86-64. From this directory with a new destination, run the following.

```sh
python -m pip install numpy==2.2.6 rasterio==1.4.3 pyproj==3.7.1 requests==2.32.5
python generate.py --out /tmp/breck-current
python verify_breck.py /tmp/breck-current
python -m pip install playwright==1.55.0
python -m playwright install chromium --only-shell
python viewer_test.py viewer --data /tmp/breck-current
python viewer_test.py https://austfi.github.io/breckenridge-wind/
```

For historical experiments use --cycle YYYYMMDDHH --first-lead 1 --hours 6 --replay with a different output directory. The live verifier rejects replays. The independent UI test checks real map data, phone and desktop layouts, times, stepping and wind direction. Viewer changes need to be copied from viewer/ to breckenridge-wind/ in Austfi/austfi.github.io. Model refreshes do not require a site rebuild.
