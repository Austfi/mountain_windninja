# Breckenridge surface inputs

Both solvers use the same WindNinja landscape. The 14.4 km square covers eastings 398100–412500 m and northings 4362800–4377200 m in UTM zone 13N (EPSG 32613). A 480 by 480 grid at 30 m matches the bare-earth 3DEP DEM. Tree heights remain separate from the terrain so that the solver does not count them twice.

## Reproducible source

On December 25, 2026 we downloaded three public [USGS LANDFIRE 2025](https://lfps.usgs.gov/arcgis/rest/services/Landfire_LF2025) layers. The source snapshot uses a nearest-neighbor export with no rendering. It contains signed 16-bit little-endian pixels, north-first for each of the three layers in this order, compressed with XZ then encoded as base64. The source hash covers those uncompressed pixels. The provenance record gives each full request URL and pixel hash. Source files do not include observations, tokens or site assets.

| Product | Units | WindNinja band |
| --- | --- | --- |
| [Forest canopy cover](https://landfire.gov/fuel/cc) | Percent, assigned classes | 5 |
| [Forest canopy height](https://landfire.gov/sites/default/files/DataDictionary/LF2025/LF2025_CHADD.pdf) | Class midpoints in tenths of metres | 6 |
| [FBFM40](https://landfire.gov/fuel/fbfm40) | Scott and Burgan fuel model | 4 |

The script converts LANDFIRE barren code 99 to WindNinja barren code 90. [WindNinja 4.0.0](https://github.com/firelab/windninja/blob/4.0.0/src/ninja/readInputFile.cpp#L429-L551) reads only the elevation in band 1 and bands 4, 5 and 6 for this eight-band GeoTIFF. Slope and aspect are terrain derivatives. Unused bands 7 and 8 are zero. Do not use this specialized landscape as a wildfire fuels dataset.

## Roughness and interpretation

The [native surface model](https://github.com/firelab/windninja/blob/4.0.0/src/ninja/ninja.cpp#L3988-L4095) chooses canopy height when cover is at least 5% and height is positive. Otherwise the relevant fuel-bed depth or nonburnable class sets element height. Roughness length equals 10% of element height and displacement height equals 75%. The companion z0.asc grid contains the same roughness lengths, in metres, at the 30 m source-cell centres. The presence of that file alone does not prove that a given OpenFOAM build used spatial wall coefficients. Standard [WindNinja 4.0.0](https://github.com/firelab/windninja/blob/4.0.0/src/ninja/ninjafoam.cpp#L695-L760) uses domain means for several boundary parameters.

The deployed [OpenFOAM extension](../windninja-4-spatial/breck-wall.patch) evaluates the local z0 at each ground face centre in projected coordinates. The inlet retains WindNinja’s domain mean. Each solver process reports ground face count and roughness statistics while computing wall friction. The publisher checks both reports and retains them in the hourly momentum provenance. This represents aerodynamic drag at the lower boundary. It cannot resolve airflow within individual tree crowns.

Of 230,400 cells, 138,383 pass the canopy criterion (60.06%). Mean cover across the domain is 27.92%. The difference matters because partial cover qualifies a cell for the canopy height rule. All three verification points fall on open cells in the 30 m input. The station sample records describe that exact input cell, before solver resampling. The data represent mapped annual conditions. They cannot resolve individual trees, current snow burial or recent clearing, and occasional above-treeline canopy classifications should be checked in the field.

For the mass solver, [output height is relative to roughness elements](https://github.com/firelab/windninja/blob/4.0.0/src/ninja/ninja.cpp#L1360-L1397). When momentum output height is unresolved, [a local profile](https://github.com/firelab/windninja/blob/4.0.0/src/ninja/ninjafoam.cpp#L2741-L2765) adjusts wind to the requested height above those elements. Otherwise the solver samples a surface above the DEM. Use the actual instrument heights and exposure details when evaluating station agreement.

## Checks

Run these commands from the directory containing landscape.py with the forecast dependencies installed. Supply an already prepared 480 by 480 DEM at the indicated location.

```sh
python check_landscape.py
python landscape.py /tmp/breck.tif /tmp/landscape.tif
python landscape.py --refresh /tmp/breck.tif /tmp/landscape.tif
```

The offline command writes the GeoTIFF and companion z0.asc and z0.prj. The optional refresh rechecks every source pixel against the pinned snapshot before writing anything. If USGS changes the data, inspect the spatial changes, fuel codes and units and revise the pinned hash and tests as a separate input revision.
