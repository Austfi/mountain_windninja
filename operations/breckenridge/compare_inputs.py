"""NOAA deterministic wind grids for matched Breckenridge comparisons.

A missing field is a gap. Never change cycle, lead, product or height on a miss.
"""

import re
from datetime import datetime, timedelta

import numpy as np
import rasterio as rio
import requests
from pyproj import Proj
from rasterio.warp import Resampling, reproject, transform_bounds
from rasterio.windows import Window, from_bounds

from generate import CRS, HOUR, PAD, UTM, check, grid_relative, http, sha, stamp

HEIGHT = {"hrrr80": 80, "rrfs80": 80, "nbm": 10}
SHAPE = (482, 482)
BOUNDS = rio.transform.array_bounds(*SHAPE, PAD)
# Inventory names differ from rasterio/GDAL element names for the blend.
UV = {"UGRD": ("UGRD", "[m/s]"), "VGRD": ("VGRD", "[m/s]")}
BLEND = {"WIND": ("WindSpd", "[m/s]"), "WDIR": ("WindDir", "[deg true]")}


class FieldUnavailable(RuntimeError):
    """An upstream file or field is unavailable. Invalid data is a hard error."""


def source_url(model, cycle, lead):
    check(model in HEIGHT, "Unknown comparison model")
    check(
        isinstance(cycle, datetime)
        and cycle.utcoffset() == timedelta(0)
        and not (cycle.minute or cycle.second or cycle.microsecond),
        "Expected a UTC cycle hour",
    )
    check(
        type(lead) is int and 1 <= lead <= 18,
        "Expected lead in hours from 1 through 18",
    )
    day, hr = cycle.strftime("%Y%m%d"), cycle.strftime("%H")
    if model == "hrrr80":
        return (
            f"https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.{day}/conus/"
            f"hrrr.t{hr}z.wrfsfcf{lead:02d}.grib2"
        )
    if model == "rrfs80":
        # Non-synoptic cycles also publish hour-end records in the subhourly file.
        return (
            f"https://noaa-rrfs-ops-pds.s3.amazonaws.com/rrfs.{day}/{hr}/"
            f"rrfs.t{hr}z.2dfld.3km.subh.f{lead:03d}.conus.grib2"
        )
    return (
        f"https://noaa-nbm-grib2-pds.s3.amazonaws.com/blend.{day}/{hr}/core/"
        f"blend.t{hr}z.core.f{lead:03d}.co.grib2"
    )


def _fetch(url, span=None):
    headers = {}
    if span:
        start, end = span
        headers["Range"] = f"bytes={start}-{end if end is not None else ''}"
    try:
        with http.get(url, headers=headers, stream=True, timeout=(8, 45)) as r:
            if r.status_code in (404, 408, 410, 429) or r.status_code >= 500:
                raise FieldUnavailable(f"HTTP {r.status_code} for {url}")
            r.raise_for_status()
            if span is None:
                check(r.status_code == 200, "Incomplete inventory response")
                return r.text
            check(r.status_code == 206, "Server did not honor the GRIB byte range")
            match = re.fullmatch(
                r"bytes (\d+)-(\d+)/(\d+)", r.headers.get("Content-Range", "")
            )
            check(match, "Missing content range")
            a, b, size = map(int, match.groups())
            check(
                a == start
                and b == (size - 1 if end is None else end)
                and a <= b < size
                and b - a < 32_000_000,
                "Wrong GRIB byte range",
            )
            data = r.content
            check(
                len(data) == b - a + 1 == int.from_bytes(data[8:16], "big"),
                "Truncated or multiple GRIB messages",
            )
            return data
    except (
        requests.Timeout,
        requests.ConnectionError,
        requests.exceptions.RetryError,
    ) as exc:
        raise FieldUnavailable(f"NOAA download failed for {url}") from exc


def _spans(text, model, cycle, lead):
    return _level_spans(
        text,
        model,
        cycle,
        lead,
        f"{HEIGHT[model]} m above ground",
        BLEND if model == "nbm" else UV,
    )


def _level_spans(text, model, cycle, lead, level, keys):
    rows = [s.split(":") for s in text.splitlines() if s.strip()]
    check(
        rows and all(len(r) >= 6 and r[2] == f"d={cycle:%Y%m%d%H}" for r in rows),
        "Malformed inventory or incorrect source cycle",
    )
    hour = f"{lead} hour fcst"
    spans = {}
    for key in keys:
        # Exclude standard deviation, percentiles, gusts, maxima and subhourly steps.
        matches = [
            i
            for i, r in enumerate(rows)
            if r[3:6] == [key, level, hour] and not any(r[6:])
        ]
        if not matches:
            raise FieldUnavailable(
                f"Missing {model} {key} {level} at {hour} for {stamp(cycle)}"
            )
        check(len(matches) == 1, f"Ambiguous {model} {key} field")
        i = matches[0]
        a = int(rows[i][1])
        # The RRFS hour-end V component may be the final message in the file.
        b = int(rows[i + 1][1]) - 1 if i + 1 < len(rows) else None
        check(a >= 0 and (b is None or b > a), "Invalid GRIB offsets")
        spans[key] = a, b
    return spans


def _check_tags(tags, model, key, cycle, lead, *, short_name=None):
    if short_name is None:
        short_name = f"{HEIGHT[model]}-HTGL"
    if model == "hrrr_profile" and key == "HGT":
        var, unit = "HGT", "[gpm]"
    else:
        var, unit = (BLEND if model == "nbm" else UV)[key]
    check(
        tags["GRIB_ELEMENT"] == var
        and tags["GRIB_UNIT"] == unit
        and tags["GRIB_SHORT_NAME"] == short_name
        and tags["GRIB_PDS_PDTN"] == "0",
        f"Wrong {model} {key} variable, level, units or product",
    )
    check(
        int(tags["GRIB_REF_TIME"].split()[0]) == int(cycle.timestamp())
        and int(tags["GRIB_VALID_TIME"].split()[0])
        == int((cycle + lead * HOUR).timestamp())
        and int(tags["GRIB_FORECAST_SECONDS"]) == lead * 3600,
        "Wrong GRIB times",
    )


def _read(data, model, key, cycle, lead, *, short_name=None):
    relative = grid_relative(data)
    check(relative == (model != "nbm"), f"Unexpected {model} wind frame")
    with rio.MemoryFile(data, ext=".grib2") as mem, mem.open() as src:
        _check_tags(src.tags(1), model, key, cycle, lead, short_name=short_name)
        shape, spacing = (
            ((1597, 2345), 2539.703) if model == "nbm" else ((1059, 1799), 3000)
        )
        check(
            src.count == 1
            and src.shape == shape
            and max(abs(d - spacing) for d in src.res) < 1,
            f"Unexpected {model} grid",
        )
        # Retain a native-grid halo for component interpolation at the domain edges.
        box = from_bounds(
            *transform_bounds(CRS, src.crs, *BOUNDS), transform=src.transform
        )
        window = Window(
            int(box.col_off) - 3,
            int(box.row_off) - 3,
            int(box.width) + 7,
            int(box.height) + 7,
        )
        values = src.read(1, window=window, masked=True)
        check(
            values.shape == (window.height, window.width)
            and not np.ma.is_masked(values)
            and np.isfinite(values).all(),
            "Missing input cells",
        )
        return (
            values.data.astype("float64"),
            src.crs,
            src.window_transform(window),
            relative,
        )


def _components(fields):
    if "WIND" in fields:
        # NBM core WDIR is meteorological FROM true north. Interpolating angles
        # directly across north (e.g. 350 to 10 degrees) reverses the wind.
        speed, bearing = fields["WIND"], fields["WDIR"]
        check(
            0 <= speed.min()
            and speed.max() < 120
            and 0 <= bearing.min()
            and bearing.max() <= 360,
            "Invalid NBM winds",
        )
        angle = np.radians(bearing)
        return -speed * np.sin(angle), -speed * np.cos(angle)
    u, v = fields["UGRD"], fields["VGRD"]
    check(np.hypot(u, v).max() < 120, "Invalid native wind components")
    return u, v


def _warp(array, crs, transform):
    out = np.empty(SHAPE, "float64")
    reproject(
        array,
        out,
        src_transform=transform,
        src_crs=crs,
        dst_crs=CRS,
        dst_transform=PAD,
        dst_nodata=np.nan,
        resampling=Resampling.bilinear,
    )
    check(np.isfinite(out).all(), "Missing projected input cells")
    return out


def _rotation(crs, relative):
    # Same rotation as generate.forcing. NBM components already refer to true north.
    y, x = np.indices(SHAPE)
    lon, lat = UTM(*(PAD * (x + 0.5, y + 0.5)), inverse=True)
    gamma = Proj(crs).get_factors(lon, lat).meridian_convergence if relative else 0
    local = UTM.get_factors(lon, lat).meridian_convergence
    return gamma, local


def _project(fields, crs, transform, relative):
    u, v = (_warp(a, crs, transform) for a in _components(fields))
    gamma, local = _rotation(crs, relative)
    speed = np.hypot(u, v)
    direction = (270 - np.degrees(np.arctan2(v, u)) + gamma - local) % 360
    check(
        0 < speed.max() < 120 and np.isfinite(direction).all(),
        "Invalid projected winds",
    )
    return speed, direction


def get_field(model, cycle, lead, *, native=None):
    """Return 482x482 speed (m/s), FROM angle (UTM degrees) and matched source metadata."""
    check(
        native is None or (model == "hrrr80" and native == {}), "Invalid native cache"
    )
    url = source_url(model, cycle, lead)
    spans = _spans(_fetch(url + ".idx"), model, cycle, lead)
    fields, provenance = {}, {}
    geometry = None
    for key, span in spans.items():
        data = _fetch(url, span)
        values, crs, transform, relative = _read(data, model, key, cycle, lead)
        grid = (crs, transform, values.shape, relative)
        check(geometry is None or geometry == grid, "Wind fields have different grids")
        geometry = grid
        fields[key] = values
        provenance[key] = {
            "sha256": sha(data),
            "byte_range": [span[0], span[0] + len(data) - 1],
            "grid_relative": relative,
        }
    speed, direction = _project(fields, crs, transform, relative)
    metadata = {
        "model": model,
        "cycle": stamp(cycle),
        "valid_time": stamp(cycle + lead * HOUR),
        "lead": lead,
        "height_m_agl": HEIGHT[model],
        "url": url,
        "fields": provenance,
    }
    if native is not None:
        # Retain the native components for this lead only. The profile must
        # mask subterranean pressure levels before horizontal interpolation.
        native.update(fields=fields, geometry=geometry, metadata=metadata)
    return speed, direction, metadata
