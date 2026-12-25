"""Build the WindNinja landscape from the operational DEM and public LANDFIRE data.

Source pixels are frozen so hourly jobs need no GIS service. Run this module with
--refresh to check USGS and recreate the snapshot, rejecting any changed cells.
The GeoTIFF is deliberately for WindNinja only, not a wildfire fuels product.
"""

import argparse
import base64
import hashlib
import json
import lzma
from pathlib import Path
import textwrap
from urllib.parse import urlencode

import numpy as np
import rasterio
import requests
from rasterio.transform import from_origin

SNAPSHOT = Path(__file__).with_name("landfire_2025.txt")
SOURCE_SHA256 = "faee96885e1cabc90cf8131f850c895ae6b3db9776825fe1956e07c374e3eebc"
LAYERS = ("CC", "CH", "FBFM40")
SHAPE = (480, 480)
TRANSFORM = from_origin(398100, 4377200, 30, 30)
CRS = "EPSG:32613"
PRODUCT = "LANDFIRE 2025"
# The same three station locations used by the operational wind comparison.
SITES = {
    "CABP6": (404433.0, 4372143.8),
    "CABP8": (405169.9, 4369814.8),
    "CAHSB": (406119.6, 4370091.8),
}
BANDS = (
    "elevation_m",
    "slope_deg",
    "aspect_deg",
    "fuel_model_for_windninja",
    "canopy_cover_percent",
    "canopy_height_dm",
    "cbh_unused",
    "cbd_unused",
)

# WindNinja 4.0.0 src/ninja/ninja.cpp, getFuelBedDepth (feet) and
# computeSurfPropForCell (metres). Only codes present in this fixed footprint.
BED_FT = {
    101: 0.4,
    102: 1.0,
    121: 0.9,
    122: 1.5,
    123: 1.8,
    141: 1.0,
    142: 1.0,
    144: 3.0,
    161: 0.6,
    162: 1.0,
    165: 1.0,
    181: 0.2,
    182: 0.2,
    183: 0.3,
    184: 0.4,
    185: 0.6,
    186: 0.3,
    188: 0.3,
    189: 0.6,
}
ELEMENT_M = {
    **{code: feet * 0.3048 for code, feet in BED_FT.items()},
    90: 0.00230769,
    91: 5.0,
    92: 0.00076923,
    98: 0.00153846,
}


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _url(layer):
    base = (
        "https://lfps.usgs.gov/arcgis/rest/services/Landfire_LF2025/"
        f"LF2025_{layer}_CONUS/ImageServer/exportImage?"
    )
    return base + urlencode(
        dict(
            f="image",
            bbox="398100,4362800,412500,4377200",
            bboxSR=32613,
            imageSR=32613,
            size="480,480",
            format="tiff",
            pixelType="S16",
            interpolation="RSP_NearestNeighbor",
            renderingRule='{"rasterFunction":"None"}',
            noData=-9999,
        )
    )


def _grid(dataset, count):
    _check(
        dataset.shape == SHAPE
        and dataset.crs == CRS
        and dataset.transform.almost_equals(TRANSFORM)
        and dataset.count == count,
        "Landscape grid or band count changed",
    )


def _raw(stack):
    raw = np.asarray(stack, dtype="<i2").tobytes()
    _check(_sha(raw) == SOURCE_SHA256, "LANDFIRE source checksum changed")
    return raw


def refresh(dest=SNAPSHOT):
    """Recreate the snapshot from the official no-rendering export endpoints."""
    stack = []
    for layer in LAYERS:
        response = requests.get(_url(layer), timeout=(12, 75))
        response.raise_for_status()
        with rasterio.MemoryFile(response.content) as mem, mem.open() as src:
            _grid(src, 1)
            _check(src.dtypes == ("int16",) and src.read_masks(1).all(), "Bad source")
            stack.append(src.read(1))
    packed = base64.b64encode(lzma.compress(_raw(stack))).decode("ascii")
    dest.write_text("\n".join(textwrap.wrap(packed, 96)) + "\n", encoding="ascii")


def source_layers(path=SNAPSHOT):
    # Check the exact 480 x 480 x 3 signed 16-bit little-endian samples.
    encoded = b"".join(Path(path).read_bytes().split())
    data = base64.b64decode(encoded, validate=True)
    decoder = lzma.LZMADecompressor(memlimit=32 * 1024**2)
    raw = decoder.decompress(data, max_length=3 * 480 * 480 * 2 + 1)
    _check(
        decoder.eof and not decoder.unused_data and _sha(raw) == SOURCE_SHA256,
        "Corrupt or changed LANDFIRE snapshot",
    )
    return np.frombuffer(raw, dtype="<i2").reshape(3, *SHAPE)


def surface(cc, ch, fm):
    """Mirror native 4.0.0 surface elements for the optional spatial wall condition."""
    _check(
        np.all((cc >= 0) & (cc <= 100)) and np.all((ch >= 0) & (ch < 1000)),
        "Invalid LANDFIRE cover or height",
    )
    # LANDFIRE NB9 is barren. WindNinja 4 treats code 90 as barren, 99 as unknown.
    model = np.where(fm == 99, 90, fm)
    height = np.full(SHAPE, np.nan)
    for code, depth in ELEMENT_M.items():
        height[model == code] = depth
    _check(np.isfinite(height).all(), "Unsupported or missing LANDFIRE fuel code")
    trees = (cc >= 5) & (ch > 0)
    height[trees] = ch[trees] / 10.0
    _check(0 < trees.sum() < trees.size, "Refusing uniform vegetation")
    return model, trees, height


def build_landscape(dem_path, output_path):
    """Retain bare-earth elevation. Write both solvers' shared 8-band input."""
    _check(
        Path(dem_path).resolve() != Path(output_path).resolve(), "Would overwrite DEM"
    )
    with rasterio.open(dem_path) as src:
        _grid(src, 1)
        z = src.read(1, out_dtype="float32")
        _check(
            src.read_masks(1).all() and z.min() > 2000 and 3900 < z.max() < 4600,
            "Invalid Breckenridge elevation",
        )
    cc, ch, fm = source_layers()
    model, trees, height = surface(cc, ch, fm)
    z0 = height * 0.1
    # North-first rows. Aspect points downhill, clockwise from grid north.
    dz_south, dz_east = np.gradient(z, 30.0)
    slope = np.degrees(np.arctan(np.hypot(dz_east, dz_south)))
    aspect = np.where(slope > 0, np.degrees(np.arctan2(-dz_east, dz_south)) % 360, 0)
    unused = np.zeros_like(z)
    arrays = (z, slope, aspect, model, cc, ch, unused, unused)
    # v4.0.0 readInputFile.cpp:429–545 detects >=8 bands. It reads bands 1,4,5,6.
    # The unused crown base height and bulk density bands have no model effect.
    with rasterio.open(
        output_path,
        "w",
        driver="GTiff",
        width=480,
        height=480,
        dtype="float32",
        nodata=-9999,
        count=8,
        crs=CRS,
        transform=TRANSFORM,
        compress="deflate",
        predictor=3,
        interleave="band",
    ) as out:
        for band, (arr, desc) in enumerate(zip(arrays, BANDS, strict=True), 1):
            out.write(arr.astype("float32", copy=False), band)
            out.set_band_description(band, desc)
        out.update_tags(
            landcover=PRODUCT,
            source_sha256=SOURCE_SHA256,
            model="WindNinja 4.0.0",
            barren_mapping="99 to 90",
        )
    stations = {}
    with rasterio.open(output_path) as src:
        _grid(src, 8)
        for band, arr in enumerate(arrays, 1):
            _check(np.array_equal(src.read(band), arr), f"Bad landscape band {band}")
        for name, coords in SITES.items():
            p = src.index(*coords)
            stations[name] = dict(
                canopy_height_m=float(ch[p]) / 10,
                cover_pct=int(cc[p]),
                fuel_code=int(fm[p]),
                windninja_fuel_code=int(model[p]),
                z0_m=round(float(z0[p]), 9),
                displacement_m=round(float(height[p]) * 0.75, 9),
            )
    # North-first UTM grid consumed by the OpenFOAM spatial wall extension.
    # Nine decimal places retain even the smallest native z0 (snow/ice).
    path = Path(output_path).with_name("z0.asc")
    _check(path.resolve() != Path(dem_path).resolve(), "Would overwrite DEM")
    header = (
        "ncols 480\nnrows 480\nxllcorner 398100\nyllcorner 4362800\n"
        "cellsize 30\nNODATA_value -9999"
    )
    np.savetxt(path, z0, fmt="%.9f", header=header, comments="")
    path.with_suffix(".prj").write_text(
        rasterio.crs.CRS.from_epsg(32613).to_wkt(version="WKT1_ESRI"), encoding="ascii"
    )
    with rasterio.open(path) as src:
        _grid(src, 1)
        grid = src.read(1)
        _check(
            grid.min() > 0 and np.allclose(grid, z0, rtol=1e-6, atol=1e-11),
            "Invalid or misaligned surface roughness",
        )
    return dict(
        product=PRODUCT,
        z0_sha256=_sha(path.read_bytes()),
        resolution_m=30,
        crs=CRS,
        bands=8,
        sha256=_sha(Path(output_path).read_bytes()),
        source_sha256=SOURCE_SHA256,
        retrieved_utc="2026-12-25",
        sources=[
            dict(name=name, url=_url(name), sha256=_sha(arr.tobytes()))
            for name, arr in zip(LAYERS, (cc, ch, fm), strict=True)
        ],
        checksum_encoding="LANDFIRE pixel values, signed little-endian int16, north first",
        canopy_fraction=round(float(trees.mean()), 8),
        canopy_cells=int(trees.sum()),
        max_canopy_height_m=float(ch.max()) / 10,
        z0_min_m=round(float(z0.min()), 9),
        z0_max_m=round(float(z0.max()), 9),
        z0_mean_m=round(float(z0.mean()), 8),
        station_cells=stations,
        barren_cells=int((fm == 99).sum()),
        nodata_cells=0,
        snow_adjustment=False,
        roughness_reference="30 m input cells before solver resampling",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh", action="store_true")
    parser.add_argument("dem", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.refresh:
        refresh()
    print(json.dumps(build_landscape(args.dem, args.output), indent=2, allow_nan=False))
