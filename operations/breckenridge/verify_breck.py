"""Fail-closed public release check. Usage: python verify_breck.py public/data [previous/latest.json]

The JSON printed to stdout is a model-grid QA report. It is not an observation or
an assessment of skill against a measured wind. Only Python's stdlib is needed.
"""

import hashlib
import json
import math
import re
import sys
from datetime import datetime, UTC, timedelta
from pathlib import Path

# USGS GNIS / National Map Gazetteer, UTM 13N (EPSG:32613), from the existing
# Breckenridge wind site's labels.json. These are terrain marks, not sensors.
PEAKS = {
    "Peak 6": (404439.7, 4372168.8, 179626),
    "Peak 7": (404942.7, 4370454.3, 179627),
    "Peak 8": (405171.9, 4369814.6, 179628),
    "Peak 9": (404926.4, 4367466.9, 179647),
    "Peak 10": (405102.3, 4366536.6, 179648),
}
# Station coords from github.com/Austfi/breckwx/blob/main/weathernext3_elevation.py
# 2026-12-20 station records, transformed to EPSG:32613, rounded to 0.1 m.
STATIONS = {
    "CABP6": (404433.0, 4372143.8, "Peak 6"),
    "CABP8": (405169.9, 4369814.8, "Peak 8"),
    "CAHSB": (406119.6, 4370091.8, "Horseshoe Bowl"),
}
IMAGE = "ghcr.io/austfi/mountain-windninja@sha256:fe9547cb3783781ac9e88be0829445c4c0f3c4d952533a62ee3b9226d85cb0e4"
HOUR = timedelta(hours=1)


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def time(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def digest(value):
    return isinstance(value, str) and bool(re.fullmatch("[a-f0-9]{64}", value))


def numbers(a):
    return (
        isinstance(a, list)
        and len(a) == 10000
        and all(type(v) in (int, float) and math.isfinite(v) for v in a)
    )


def read_asc(path, expected, x, y):
    raw = path.read_bytes()
    require(
        hashlib.sha256(raw).hexdigest() == expected, f"Checksum mismatch {path.name}"
    )
    lines = raw.decode("ascii").strip().splitlines()
    require(len(lines) == 106, f"Not a 100-row ESRI grid: {path.name}")
    fields = dict(
        (k.lower(), float(v)) for k, v in (line.split() for line in lines[:6])
    )
    expected_fields = dict(
        ncols=100, nrows=100, xllcorner=x, yllcorner=y, cellsize=100, nodata_value=-9999
    )
    require(
        all(abs(fields[k] - v) < 1e-5 for k, v in expected_fields.items()),
        f"Bad grid origin or cell size {path.name}",
    )
    cells = []
    for line in lines[6:]:
        row = [float(v) for v in line.split()]
        require(len(row) == 100, f"Ragged grid {path.name}")
        cells.extend(row)
    require(numbers(cells), f"Non-finite values {path.name}")
    prj = path.with_suffix(".prj").read_text()
    require(
        "UTM_Zone_13N" in prj and "WGS_1984" in prj,
        f"Unexpected projection {path.name}",
    )
    return cells


def verify(root, previous=None):
    f = json.loads((root / "latest.json").read_text())
    p = json.loads((root / "files/provenance.json").read_text())
    for key, value in f.items():
        if key not in ("hours", "elevation"):
            require(p[key] == value, f"Manifest mismatch: {key}")
    expected = dict(
        replay=False,
        width=100,
        height=100,
        resolution_m=100,
        height_m=10,
        wind_units="m/s",
        solver="mass_conservation",
        model="HRRR",
        windninja_version="4.0.0",
        vegetation="trees",
        crs="EPSG:32613",
        row_order="north-to-south",
        center=[-106.101, 39.474],
    )
    require(
        f["replay"] is False and all(f[k] == v for k, v in expected.items()),
        "Unexpected model/grid or replay",
    )
    require(
        p["windninja_image"] == IMAGE
        and p["upstream_commit"] == "f1ec520882ae50a08e5a3b251311aa7314e12443"
        and "WindNinja version: 4.0.0"
        in [s.strip() for s in p["cli_version"].splitlines()]
        and p["speed_file_units"] == "mph"
        and p["direction_file_units"] == "meteorological degrees from true north"
        and p["component_frame"] == "earth-relative east and north"
        and p["terrain_size_m"] == 14400
        and p["display_size_m"] == 10000
        and p["diurnal_winds"] is False,
        "Unexpected model provenance",
    )
    require(
        p["terrain"]["url"].startswith(
            "https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/"
        )
        and "n40w107" in p["terrain"]["url"]
        and digest(p["terrain"]["sha256"]),
        "Bad USGS provenance",
    )
    require(len(f["hours"]) == len(p["hours"]) == 6, "Require six complete valid hours")
    issue = time(f["cycle"])
    now = datetime.now(UTC)
    created = time(f["generated_at"])
    require(
        issue.minute == issue.second == 0
        and issue <= created
        and -timedelta(minutes=5) <= now - created < timedelta(minutes=90)
        and now - issue < 6 * HOUR,
        "Invalid, old, or future publish timestamp",
    )
    if previous:
        last = json.loads(previous.read_text())
        require(
            issue >= time(last["cycle"])
            and time(f["hours"][-1]["valid_time"])
            >= time(last["hours"][-1]["valid_time"]),
            "Cannot move current coverage backward",
        )
    first = time(f["hours"][0]["valid_time"])
    require(
        created - timedelta(minutes=90) <= first <= created + HOUR
        and time(f["hours"][-1]["valid_time"]) >= now + 2 * HOUR,
        "Insufficient current and future coverage",
    )
    z = f["elevation"]
    require(
        numbers(z) and 2000 < min(z) < 3350 and 3900 < max(z) < 4650,
        "Invalid display terrain",
    )
    x, y = f["x0"], f["y0"]
    require(abs(x - 400300) <= 120 and abs(y - 4365000) <= 120, "Wrong UTM domain")
    b = f["bounds"]
    require(
        abs(b["west"] + 106.16) < 0.005
        and abs(b["east"] + 106.042) < 0.005
        and abs(b["south"] - 39.429) < 0.004
        and abs(b["north"] - 39.519) < 0.004,
        "Bad geographic bounds",
    )

    def point(px, py):
        col, row = int((px - x) // 100), 99 - int((py - y) // 100)
        require(0 <= col < 100 and 0 <= row < 100, "Point outside the solved core")
        distance = math.hypot(px - x - 100 * col - 50, py - y - 100 * (99 - row) - 50)
        i = row * 100 + col
        require(
            distance < 71 and z[i] > 3200, "Unreasonable station/peak sample or height"
        )
        return dict(index=i, distance_m=round(distance, 1), grid_elevation_m=z[i])

    peaks = {
        name: dict(**point(px, py), gnis_id=gid)
        for name, (px, py, gid) in PEAKS.items()
    }
    stations = {
        name: dict(**point(px, py), label=label)
        for name, (px, py, label) in STATIONS.items()
    }
    require(
        all(pt["grid_elevation_m"] > 3650 for pt in peaks.values()),
        "Unexpected peak elevation",
    )
    hours = []
    pairs = set()
    asc = set()
    worst = 0
    for i, (h, source) in enumerate(zip(f["hours"], p["hours"], strict=True)):
        lead = h["lead"]
        valid = time(h["valid_time"])
        require(
            type(lead) is int
            and 1 <= lead <= 18
            and valid == issue + lead * HOUR == first + i * HOUR,
            f"Non-contiguous valid hour or incorrect lead {i}",
        )
        url = f"https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.{issue:%Y%m%d}/conus/hrrr.t{issue:%H}z.wrfsfcf{lead:02d}.grib2"
        require(
            source["source"] == url and digest(source["config_sha256"]),
            "Wrong source or missing configuration",
        )
        require(
            all(
                h[k] == source[k]
                for k in ["lead", "valid_time", "speed_file", "direction_file"]
            ),
            "Wrong valid time or mismatched raster identifiers",
        )
        for key in ["UGRD", "VGRD"]:
            comp = source["input_grids"][key]
            a, c = comp["byte_range"]
            require(
                digest(comp["sha256"])
                and c > a >= 0
                and type(comp["grid_relative"]) is bool,
                "Invalid input provenance",
            )
        grids = []
        for key, ext in [("speed", "vel"), ("direction", "ang")]:
            file = f"files/breck_{issue:%Y%m%d%H}_f{lead:02d}_{ext}.asc"
            require(h[key + "_file"] == file, "Unexpected output path")
            asc.add(file)
            grids.append(read_asc(root / file, source[key + "_sha256"], x, y))
        signature = (source["speed_sha256"], source["direction_sha256"])
        require(signature not in pairs, "Duplicate hourly speed/direction pair")
        pairs.add(signature)
        speeds, angles = grids
        require(
            0 <= min(speeds) <= max(speeds) < 280
            and max(speeds) > 0
            and 0 <= min(angles) <= max(angles) <= 360,
            "Invalid mph or direction",
        )
        require(numbers(h["u"]) and numbers(h["v"]), "Incomplete component arrays")
        err = max(
            math.hypot(
                u + s * 0.44704 * math.sin(math.radians(a)),
                v + s * 0.44704 * math.cos(math.radians(a)),
            )
            for s, a, u, v in zip(speeds, angles, h["u"], h["v"], strict=True)
        )
        require(err <= 0.000075, f"Raster/vector mismatch at lead {lead}: {err} m/s")
        worst = max(err, worst)

        def sample(points, speeds=speeds, angles=angles):
            return {
                name: dict(
                    mph=round(speeds[d["index"]], 2),
                    from_deg_true=round(angles[d["index"]], 1) % 360
                    if speeds[d["index"]] >= 1
                    else None,
                )
                for name, d in points.items()
            }

        baseline = {}
        for name, site in stations.items():
            ref = source["hrrr_at_cells"][name]
            u, v = ref["u_mps"], ref["v_mps"]
            mps = math.hypot(u, v)
            require(
                ref["index"] == site["index"] and 0 <= mps < 120,
                "Invalid HRRR reference sample",
            )
            baseline[name] = dict(
                mph=round(mps / 0.44704, 2),
                from_deg_true=round(math.degrees(math.atan2(-u, -v)) % 360, 1) % 360
                if mps >= 0.44704
                else None,
            )
        hours.append(
            dict(
                valid_time=h["valid_time"],
                lead=lead,
                grid_mph=dict(
                    min=round(min(speeds), 2),
                    max=round(max(speeds), 2),
                    mean=round(sum(speeds) / len(speeds), 2),
                ),
                peaks=sample(peaks),
                station_locations=sample(stations),
                hrrr_at_same_cells=baseline,
            )
        )
    require(
        {str(path.relative_to(root)) for path in (root / "files").glob("*.asc")} == asc,
        "Extraneous grids",
    )
    return dict(
        status="pass",
        cycle=f["cycle"],
        generated_at=f["generated_at"],
        description="Nearest 100 m forecast cells, 10 m AGL. No measured wind or gusts.",
        vectors_checked=60000,
        max_uv_error_mps=round(worst, 9),
        peaks=peaks,
        stations=stations,
        hours=hours,
    )


if __name__ == "__main__":
    require(
        2 <= len(sys.argv) <= 3,
        "Usage: python verify_breck.py public/data [previous/latest.json]",
    )
    result = verify(*map(Path, sys.argv[1:]))
    print(json.dumps(result, allow_nan=False, indent=2))
