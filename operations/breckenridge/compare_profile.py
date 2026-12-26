"""Experimental HRRR initialization at 80 m above the local 3DEP terrain.

Interpolate horizontal component winds in height, using the native 80 m
winds as a lower bound. Geopotential meters approximate terrain meters.
This is a separate diagnostic run, never a fallback for the anchor.
"""

import numpy as np
import rasterio as rio

import compare_inputs as ci
from generate import CRS, DEM, HOUR, check, sha, stamp

MODEL = "hrrr_profile"
METHOD = "dem80-linear-650-625-600-v1"
LEVELS = (650, 625, 600)


def _download(url, cycle, lead, geometry):
    """Read the surface and three pressure levels from one matched wrfprsf."""
    text = ci._fetch(url + ".idx")
    spans = {}
    for level in ("surface", *LEVELS):
        surface = level == "surface"
        spans[level] = ci._level_spans(
            text,
            MODEL,
            cycle,
            lead,
            "surface" if surface else f"{level} mb",
            ("HGT",) if surface else ("HGT", "UGRD", "VGRD"),
        )
    column, provenance = {}, {}
    for level, band in spans.items():
        short = "0-SFC" if level == "surface" else f"{level * 100}-ISBL"
        fields = {}
        for key, span in band.items():
            data = ci._fetch(url, span)
            array, crs, tf, relative = ci._read(
                data,
                MODEL,
                key,
                cycle,
                lead,
                short_name=short,
            )
            check(
                (crs, tf, array.shape, relative) == geometry,
                "Profile does not match HRRR 80 m grid",
            )
            fields[key] = array
            # Scalar HGT also carries the flag in the GRIB grid definition.
            provenance[f"{key}_{level}"] = {
                "byte_range": [span[0], span[0] + len(data) - 1],
                "sha256": sha(data),
                "grid_relative": relative,
            }
        check(
            0 < fields["HGT"].min() <= fields["HGT"].max() < 7000,
            "Invalid Breckenridge geopotential height",
        )
        column[level] = fields
    return column, provenance


def _target(landscape):
    with rio.open(landscape) as src:
        check(
            src.crs == CRS and src.transform == DEM and src.shape == (480, 480),
            "Unexpected local DEM grid",
        )
        z = src.read(1, masked=True)
        check(
            not np.ma.is_masked(z) and 2000 < z.min() <= z.max() < 4600,
            "Missing or out-of-range local terrain",
        )
    return np.pad(z.data.astype("float64"), 1, mode="edge") + 80.0


def _adjust(native, column, target, speed, direction):
    crs, transform, _, relative = native["geometry"]

    def project(a):
        return ci._warp(a, crs, transform)

    base = column["surface"]["HGT"] + 80.0
    bottom = project(base)
    wind0 = ci._components(native["fields"])
    u, v = map(project, wind0)
    gamma, local = ci._rotation(crs, relative)
    rotation = gamma - local
    angle = np.radians(direction - rotation)
    check(
        np.hypot(u + speed * np.sin(angle), v + speed * np.cos(angle)).max() < 1e-5,
        "Native components do not reproduce HRRR 80 m forcing",
    )
    height, lower_u, lower_v = bottom, u, v
    u, v = u.copy(), v.copy()
    for level in LEVELS:
        z = column[level]["HGT"]
        # A pressure level below the native 80 m wind must never contaminate
        # a neighboring column when resampling the steep terrain.
        upper = project(np.maximum(z, base))
        upper_u, upper_v = (
            project(np.where(z > base, component, anchor))
            for component, anchor in zip(
                ci._components(column[level]), wind0, strict=True
            )
        )
        dz = upper - height
        check(dz.min() > -1e-6, "Reversed HRRR profile heights")
        weight = np.clip((target - height) / np.maximum(dz, 1e-5), 0.0, 1.0)
        weight[dz <= 1e-5] = 0.0
        u += weight * (upper_u - lower_u)
        v += weight * (upper_v - lower_v)
        height, lower_u, lower_v = upper, upper_u, upper_v

    adjusted = np.hypot(u, v)
    bearing = (270.0 - np.degrees(np.arctan2(v, u)) + rotation) % 360
    hold = target <= bottom
    adjusted[hold], bearing[hold] = speed[hold], direction[hold]
    check(
        0 < adjusted.max() < 120 and np.isfinite(bearing).all(),
        "Invalid profile winds",
    )
    return (
        adjusted,
        bearing,
        {
            "held_native_frac": float(hold.mean()),
            "capped_frac": float((target > height).mean()),
            "capped_max_m": float(np.maximum(target - height, 0.0).max()),
        },
    )


def get_field(cycle, lead, landscape, native, anchor):
    """Use the native HRRR 80 m arrays already downloaded for this exact lead."""
    speed, direction, meta = anchor
    surface = ci.source_url("hrrr80", cycle, lead)
    valid = stamp(cycle + lead * HOUR)
    check(
        meta == native.get("metadata")
        and meta["model"] == "hrrr80"
        and meta["height_m_agl"] == 80
        and meta["cycle"] == stamp(cycle)
        and meta["lead"] == lead
        and meta["valid_time"] == valid
        and meta["url"] == surface,
        "Wrong HRRR 80 m profile anchor",
    )
    url = surface.replace(".wrfsfcf", ".wrfprsf")
    target = _target(landscape)
    column, provenance = _download(url, cycle, lead, native["geometry"])
    adjusted, bearing, stats = _adjust(native, column, target, speed, direction)
    return (
        adjusted,
        bearing,
        {
            "model": MODEL,
            "cycle": stamp(cycle),
            "valid_time": valid,
            "lead": lead,
            "height_m_agl": 80,
            "anchor": "hrrr80",
            "url": url,
            "method": METHOD,
            "fields": provenance,
            **stats,
        },
    )
