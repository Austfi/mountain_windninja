"""Build a complete read-only Breckenridge forecast from NOAA, USGS and WindNinja."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import rasterio as rio
import requests
from pyproj import Proj
from rasterio.transform import from_origin
from rasterio.warp import reproject, Resampling
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from concurrent.futures import ThreadPoolExecutor
from landscape import build_landscape
from verify_breck import STATIONS, IMAGE, FOAM_IMAGE


CENTER = (-106.101, 39.474)
CRS = "EPSG:32613"
UTM = Proj(CRS)
CX, CY = (round(v / 100) * 100 for v in UTM(*CENTER))
DEM = from_origin(CX - 7200, CY + 7200, 30, 30)
PAD = from_origin(CX - 7230, CY + 7230, 30, 30)
HOUR = timedelta(hours=1)
http = requests.Session()
http.mount(
    "https://",
    HTTPAdapter(
        max_retries=Retry(
            total=2, backoff_factor=0.6, status_forcelist=(429, 500, 502, 503, 504)
        )
    ),
)


def check(test, msg):
    if not test:
        raise ValueError(msg)


def stamp(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def write_json(path, obj):
    path.write_text(json.dumps(obj, separators=(",", ":"), allow_nan=False) + "\n")


def terrain(root):
    for level in ["1", "13"]:
        url = f"https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/{level}/TIFF/current/n40w107/USGS_{level}_n40w107.tif"
        print("Fetching 3DEP:", url)
        try:
            source = root / "tile.tif"
            digest = hashlib.sha256()
            with http.get(url, stream=True, timeout=(12, 90)) as resp:
                resp.raise_for_status()
                with source.open("wb") as f:
                    for part in resp.iter_content(1024**2):
                        f.write(part)
                        digest.update(part)
            z = np.empty((480, 480), "float32")
            with rio.open(source) as src:
                reproject(
                    rio.band(src, 1),
                    z,
                    dst_crs=CRS,
                    dst_transform=DEM,
                    dst_nodata=np.nan,
                    resampling=Resampling.bilinear,
                )
            check(
                z.min() > 2000 and 3900 < z.max() < 4600, "Invalid 3DEP extent/values"
            )
            with rio.open(
                root / "breck.tif",
                "w",
                driver="GTiff",
                width=480,
                height=480,
                count=1,
                dtype="float32",
                transform=DEM,
                crs=CRS,
                nodata=-9999,
            ) as dst:
                dst.write(z, 1)
            print(f"3DEP {z.min():.1f}–{z.max():.1f} m")
            return z, dict(url=url, sha256=digest.hexdigest(), resampled_m=30)
        except Exception as exc:
            print("DEM source failed:", exc)
    raise RuntimeError("No valid USGS elevation source")


def inventory(cycle, lead):
    url = f"https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.{cycle:%Y%m%d}/conus/hrrr.t{cycle:%H}z.wrfsfcf{lead:02d}.grib2"
    res = http.get(url + ".idx", timeout=(8, 15))
    res.raise_for_status()
    rows = [s.split(":") for s in res.text.splitlines() if s.strip()]
    spans = {}
    for row, nxt in zip(rows, rows[1:]):
        if (
            len(row) > 5
            and row[3] in ("UGRD", "VGRD")
            and row[4] == "10 m above ground"
        ):
            check(row[2] == f"d={cycle:%Y%m%d%H}", "Wrong index cycle")
            if row[5] == f"{lead} hour fcst":
                spans[row[3]] = (int(row[1]), int(nxt[1]) - 1)
    check(len(spans) == 2, f"Missing 10m winds in {url}.idx")
    return url, spans


def select(args):
    top = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    cycles = (
        [datetime.strptime(args.cycle, "%Y%m%d%H").replace(tzinfo=UTC)]
        if args.cycle
        else [top - i * HOUR for i in range(5)]
    )
    for cycle in cycles:
        first = (
            args.first_lead
            if args.first_lead is not None
            else max(1, (top - cycle) // HOUR)
        )
        if args.replay and args.first_lead is None:
            first = 1
        leads = range(first, first + args.hours)
        print("Checking", stamp(cycle), "leads", list(leads))
        try:
            check(1 <= first and leads[-1] <= 18, "Expected forecast leads 1–18")
            records = {lead: inventory(cycle, lead) for lead in reversed(leads)}
            return cycle, [(i, *records[i]) for i in leads]
        except Exception as exc:
            print("Cycle unavailable:", exc)
    raise RuntimeError(
        "No complete recent HRRR run. Keep the last successful publication."
    )


def grid_relative(buf):
    # NOAA GRIB2 template 3.30 octet 47, flag table 3.3 bit 5.
    check(
        buf[:4] == b"GRIB" and buf[-4:] == b"7777" and buf[7] == 2,
        "Incomplete GRIB2 record",
    )
    p = 16
    while p + 5 < len(buf):
        n = int.from_bytes(buf[p : p + 4], "big")
        check(n >= 5 and p + n <= len(buf), "Bad GRIB section")
        if buf[p + 4] == 3:
            check(
                int.from_bytes(buf[p + 12 : p + 14], "big") == 30,
                "Expected Lambert grid",
            )
            return bool(buf[p + 46] & 8)
        p += n
    raise ValueError("No grid definition")


def forcing(url, spans, cycle, lead):
    arrays = []
    meta = {}
    for key in ("UGRD", "VGRD"):
        a, b = spans[key]
        r = http.get(url, headers={"Range": f"bytes={a}-{b}"}, timeout=(10, 45))
        r.raise_for_status()
        check(r.status_code == 206 and len(r.content) == b - a + 1, "Bad byte range")
        relative = grid_relative(r.content)
        meta[key] = dict(
            sha256=sha(r.content), byte_range=[a, b], grid_relative=relative
        )
        with rio.MemoryFile(r.content, ext=".grib2") as mem, mem.open() as src:
            tags = src.tags(1)
            check(
                tags["GRIB_ELEMENT"] == key
                and int(tags["GRIB_REF_TIME"].split()[0]) == int(cycle.timestamp())
                and int(tags["GRIB_VALID_TIME"].split()[0])
                == int((cycle + lead * HOUR).timestamp()),
                f"Unexpected GRIB variable or timestamps: {tags}",
            )
            check("m/s" in tags["GRIB_UNIT"], f"Unexpected units: {tags}")
            field = np.empty((482, 482), "float64")
            reproject(
                rio.band(src, 1),
                field,
                dst_crs=CRS,
                dst_transform=PAD,
                dst_nodata=np.nan,
                resampling=Resampling.bilinear,
            )
            arrays.append(field)
            lambert = Proj(src.crs)
    check(
        meta["UGRD"]["grid_relative"] == meta["VGRD"]["grid_relative"],
        "Mixed wind frames",
    )
    u, v = arrays
    y, x = np.indices(u.shape)
    lon, lat = UTM(*(PAD * (x + 0.5, y + 0.5)), inverse=True)
    # Transform Lambert azimuth to true north, then to the solver's UTM grid.
    gamma = lambert.get_factors(lon, lat).meridian_convergence if relative else 0
    local = UTM.get_factors(lon, lat).meridian_convergence
    direction = (270 - np.degrees(np.arctan2(v, u)) + gamma - local) % 360
    speed = np.hypot(u, v)
    check(0 < speed.max() < 120 and np.isfinite(direction).all(), "Invalid 10m forcing")
    return speed, direction, meta


def station_forcing(speed, direction, grid):
    """Interpolate HRRR vectors at the exact centers of the WindNinja comparison cells."""
    values = {}
    for name, (east, north, _) in STATIONS.items():
        col, row = ~grid * (east, north)
        x, y = grid * (int(col) + 0.5, int(row) + 0.5)
        px, py = ~PAD * (x, y)
        i, j = int(px - 0.5), int(py - 0.5)
        dx, dy = px - i - 0.5, py - j - 0.5
        tiles = np.s_[j : j + 2, i : i + 2]
        weights = np.outer([1 - dy, dy], [1 - dx, dx])
        yy, xx = np.indices((2, 2))
        lon, lat = UTM(*(PAD * (xx + i + 0.5, yy + j + 0.5)), inverse=True)
        a = np.radians(
            direction[tiles] + UTM.get_factors(lon, lat).meridian_convergence
        )
        m = -speed[tiles] * weights
        u, v = float(np.sum(m * np.sin(a))), float(np.sum(m * np.cos(a)))
        check(np.isfinite([u, v]).all(), "Bad HRRR reference vector")
        values[name] = dict(
            index=int(row) * 100 + int(col), u_mps=round(u, 5), v_mps=round(v, 5)
        )
    return values


def ascii_grid(path, grid, transform):
    rows, cols = grid.shape
    x, y = transform * (0, rows)
    header = f"ncols {cols}\nnrows {rows}\nxllcorner {x:.8f}\nyllcorner {y:.8f}\ncellsize {transform.a}\nNODATA_value -9999"
    np.savetxt(path, grid, fmt="%.6f", header=header, comments="")
    path.with_suffix(".prj").write_text(
        rio.crs.CRS.from_epsg(32613).to_wkt(version="WKT1_ESRI")
    )


def solve(root, valid, speed, direction, momentum, *, input_height=10, tag=""):
    check(
        (input_height, tag)
        in {
            (10, ""),
            (80, "hrrr80"),
            (80, "rrfs80"),
            (80, "hrrr80_50"),
            (80, "hrrr_profile"),
        }
        and (not momentum or not tag),
        "Unrecognized solver input",
    )
    # Only the dedicated mesh experiment changes horizontal resolution.
    # Hold the landscape, forcing grid and 10 km comparison footprint fixed.
    mesh_m = 50 if tag == "hrrr80_50" else 100
    side = 10000 // mesh_m
    name = valid.strftime("%Y%m%d%H") + ("_momentum" if momentum else "_mass")
    if tag:
        name += "_" + tag
    run = root / name
    (run / "out").mkdir(parents=True)
    (run / "landscape.tif").write_bytes((root / "landscape.tif").read_bytes())
    ascii_grid(run / "speed.asc", speed, PAD)
    ascii_grid(run / "dir.asc", direction, PAD)
    cfg = f"""num_threads = {min(2, os.cpu_count() or 1)}
elevation_file = /data/{name}/landscape.tif
initialization_method = griddedInitialization
input_speed_grid = /data/{name}/speed.asc
input_dir_grid = /data/{name}/dir.asc
input_speed_units = mps
input_wind_height = {input_height:.1f}
units_input_wind_height = m
diurnal_winds = false
year = {valid.year}
month = {valid.month}
day = {valid.day}
hour = {valid.hour}
minute = 0
time_zone = UTC
mesh_resolution = {mesh_m:.1f}
units_mesh_resolution = m
momentum_flag = {str(momentum).lower()}
{"number_of_iterations = 300" if momentum else ""}
output_wind_height = 10.0
units_output_wind_height = m
output_speed_units = mph
write_goog_output = false
write_ascii_output = true
ascii_out_resolution = -1
units_ascii_out_resolution = m
write_shapefile_output = false
output_path = /data/{name}/out
"""
    (run / "run.cfg").write_text(cfg)
    extra = ["-e", f"CPL_TMPDIR=/data/{name}"]
    if momentum and SPATIAL:
        extra += [
            "-e",
            "BRECK_Z0_ASC=/data/z0.asc",
            "-e",
            f"BRECK_Z0_AUDIT=/data/{name}/out/foam-wall",
        ]
    import time

    t0 = time.monotonic()
    cmd = [
        "docker",
        "run",
        "--rm",
        "--name",
        "wnd-" + name,
        "-v",
        f"{root}:/data",
        *extra,
        FOAM_IMAGE if momentum else IMAGE,
        "bash",
        "-c",
        'WindNinja_cli "$1/run.cfg"; rc=$?; chown -R "$2" "$1" || exit 1; exit "$rc"',
        "breck",
        f"/data/{name}",
        f"{os.getuid()}:{os.getgid()}",
    ]
    try:
        result = subprocess.run(
            cmd,
            # Bound optional runs so a stalled experiment cannot consume
            # the entire workflow budget for the six reference forecasts.
            timeout=150 if tag in ("hrrr80_50", "hrrr_profile") else 950,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
        )
    except subprocess.TimeoutExpired:
        subprocess.run(["docker", "rm", "-f", "wnd-" + name], check=False)
        raise
    print(
        name,
        "wall seconds",
        round(time.monotonic() - t0, 1),
        result.returncode,
        result.stdout[-1300:],
    )
    if result.returncode or not list((run / "out").glob("*_vel.asc")):
        print(result.stdout[-7000:])
        for log in sorted(root.rglob("log.*"))[:8]:
            print(log.name, log.read_text(errors="replace")[-650:])
        raise RuntimeError("Missing or failed solver result " + name)
    audit = []
    if momentum and SPATIAL:
        audit = [
            json.loads(p.read_text())
            for p in sorted((run / "out").glob("foam-wall.*.json"))
        ]
        print(name, "Ground wall audit", audit)
        check(
            audit and sum(item["faces"] for item in audit) > 0,
            "No roughness wall report",
        )
    (vel,) = list((run / "out").glob("*_vel.asc"))
    (ang,) = list((run / "out").glob("*_ang.asc"))
    check(
        ang.name == vel.name.replace("_vel.asc", "_ang.asc"), "Unpaired output rasters"
    )
    with rio.open(vel) as s, rio.open(ang) as a:
        check(
            s.transform == a.transform
            and s.shape == a.shape
            and min(s.shape) * mesh_m >= 12000
            and np.isclose(s.transform.a, mesh_m)
            and np.isclose(s.transform.e, -mesh_m),
            f"Unexpected solver grid: {s.shape} {s.transform}",
        )
        print(name, "native grid", s.shape, list(s.transform)[:6])
        col, row = (~s.transform) * (CX - 5000, CY + 5000)
        window = rio.windows.Window(round(col), round(row), side, side)
        t = s.window_transform(window)
        mph = s.read(1, window=window).astype(float)
        angle = a.read(1, window=window).astype(float)
    check(
        mph.shape == angle.shape == (side, side)
        and 0 <= mph.min()
        and 0 < mph.max() < 280
        and 0 <= angle.min()
        and angle.max() <= 360,
        "Bad wind or missing data in display area",
    )
    y, x = np.indices(mph.shape)
    lon, lat = UTM(*(t * (x + 0.5, y + 0.5)), inverse=True)
    true = (angle + UTM.get_factors(lon, lat).meridian_convergence) % 360
    check(
        t.almost_equals(from_origin(CX - 5000, CY + 5000, mesh_m, mesh_m)),
        "Grid misalignment",
    )
    return t, mph, true, sha(cfg.encode()), audit


SPATIAL = True


def three_models(root, valid, url, spans, cycle, lead):
    spd, ang, inputs = forcing(url, spans, cycle, lead)
    print("Solving", stamp(valid), url)
    mass = solve(root, valid, spd, ang, False)
    momentum = solve(root, valid, spd, ang, True)
    check(mass[0] == momentum[0], "Solvers disagree on grid geometry")
    ref = station_forcing(spd, ang, mass[0])
    return (valid, lead, url, inputs, ref, mass, momentum)


def build(root, out, args):
    cycle, records = select(args)
    print("Selected", stamp(cycle))
    versions = {}
    for image in sorted({IMAGE, FOAM_IMAGE}):
        subprocess.run(["docker", "pull", image], check=True, timeout=420)
        version = subprocess.check_output(
            ["docker", "run", "--rm", image, "WindNinja_cli", "--version"],
            text=True,
            timeout=60,
        )
        print(image, version)
        check(
            "WindNinja version: 4.0.0" in version.splitlines()
            and "SCM version: f1ec520882ae50a08e5a3b251311aa7314e12443" in version,
            "Version mismatch",
        )
        versions[image] = version.strip()
    z, dem_source = terrain(root)
    landscape = build_landscape(root / "breck.tif", root / "landscape.tif")
    # Keep the precise raster used by the baseline. Unused slope/aspect
    # bands may round differently across CPUs even on identical terrain.
    (out / "files").mkdir(parents=True, exist_ok=True)
    (out / "files/landscape.tif").write_bytes((root / "landscape.tif").read_bytes())
    print("Surface", landscape)
    # Each runner has four logical CPUs. No job may mix cycles or reuse another hour's files.
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [
            pool.submit(
                three_models, root, cycle + lead * HOUR, url, spans, cycle, lead
            )
            for lead, url, spans in records
        ]
        try:
            results = [job.result() for job in jobs]
        except Exception:
            for job in jobs:
                job.cancel()
            raise
    now = datetime.now(UTC)
    for momentum in [False, True]:
        image = FOAM_IMAGE if momentum else IMAGE
        emit(
            out / "momentum" if momentum else out,
            cycle,
            results,
            momentum,
            args.replay,
            z,
            dem_source,
            landscape,
            now,
            versions[image],
            image,
        )


def emit(
    out, cycle, results, momentum, replay, z, dem_source, landscape, now, version, image
):
    dest = out / "files"
    dest.mkdir(parents=True, exist_ok=True)
    hours = []
    trace = []
    grid = None
    for valid, lead, url, inputs, ref, mass, foam in results:
        t, mph, direction, cfg_hash, audit = foam if momentum else mass
        check(grid is None or t == grid, "Grid shifted between hours")
        grid = t
        prefix = f"breck_{cycle:%Y%m%d%H}_f{lead:02d}"
        vel = dest / (prefix + "_vel.asc")
        deg = dest / (prefix + "_ang.asc")
        ascii_grid(vel, mph, t)
        ascii_grid(deg, direction, t)
        detail = dict(
            valid_time=stamp(valid),
            lead=lead,
            speed_file="files/" + vel.name,
            direction_file="files/" + deg.name,
        )
        trace.append(
            dict(
                **detail,
                source=url,
                input_grids=inputs,
                hrrr_at_cells=ref,
                ground_wall=audit,
                config_sha256=cfg_hash,
                speed_sha256=sha(vel.read_bytes()),
                direction_sha256=sha(deg.read_bytes()),
            )
        )
        radians = np.radians(direction)
        hours.append(
            dict(
                **detail,
                u=np.round(-mph * 0.44704 * np.sin(radians), 4).ravel().tolist(),
                v=np.round(-mph * 0.44704 * np.cos(radians), 4).ravel().tolist(),
            )
        )
        print(f"Checked {prefix}: {mph.min():.1f}–{mph.max():.1f} mph")
    elev = np.empty((100, 100), "float32")
    reproject(
        z,
        elev,
        src_crs=CRS,
        src_transform=DEM,
        dst_crs=CRS,
        dst_transform=grid,
        dst_nodata=np.nan,
        resampling=Resampling.average,
    )
    check(elev.min() > 2000 and elev.max() > 3900, "Invalid terrain coverage")
    x0, y0 = grid * (0, 100)
    west, south = UTM(x0, y0, inverse=True)
    east, north = UTM(*(grid * (100, 0)), inverse=True)
    if not replay:
        check(
            cycle <= now < cycle + 6 * HOUR and valid > now,
            "Refusing stale or future cycle",
        )
    metadata = dict(
        generated_at=stamp(now),
        cycle=stamp(cycle),
        center=CENTER,
        width=100,
        height=100,
        crs=CRS,
        x0=x0,
        y0=y0,
        resolution_m=100,
        height_m=10,
        bounds=dict(west=west, south=south, east=east, north=north),
        solver="momentum" if momentum else "mass_conservation",
        model="HRRR",
        windninja_version="4.0.0",
        replay=replay,
        vegetation="landfire_2025",
        height_reference="above vegetation",
        wind_units="m/s",
        row_order="north-to-south",
    )
    write_json(
        dest / "provenance.json",
        dict(
            **metadata,
            windninja_image=image,
            landscape=landscape,
            openfoam=11 if momentum else None,
            iteration_limit=300 if momentum else None,
            ground_model=("breck-wall-v1" if SPATIAL else "native-mean")
            if momentum
            else "native-spatial",
            upstream_commit="f1ec520882ae50a08e5a3b251311aa7314e12443",
            cli_version=version.strip(),
            terrain=dem_source,
            forcing="10 m HRRR U/V, griddedInitialization",
            terrain_size_m=14400,
            display_size_m=10000,
            diurnal_winds=False,
            component_frame="earth-relative east and north",
            speed_file_units="mph",
            direction_file_units="meteorological degrees from true north",
            workflow_run=os.environ.get("GITHUB_RUN_ID"),
            commit=os.environ.get("GITHUB_SHA"),
            hours=trace,
        ),
    )
    write_json(
        out / "latest.json",
        dict(
            **metadata,
            elevation=np.rint(elev).astype(int).ravel().tolist(),
            hours=hours,
        ),
    )
    print("Complete", stamp(cycle), len(hours), "hours through", stamp(valid), out)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, default=Path("public/data"))
    p.add_argument("--cycle", help="Pin a UTC HRRR cycle YYYYMMDDHH")
    p.add_argument("--first-lead", type=int)
    p.add_argument("--hours", type=int, default=6)
    p.add_argument(
        "--replay", action="store_true", help="Allow an archival test with --cycle"
    )
    args = p.parse_args()
    check(
        1 <= args.hours <= 18 and (not args.replay or args.cycle),
        "Invalid duration or replay",
    )
    check(
        not args.out.exists() or not any(args.out.iterdir()),
        "Use a fresh empty staging directory",
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with (
        tempfile.TemporaryDirectory() as scratch,
        tempfile.TemporaryDirectory(dir=args.out.parent) as tmp,
    ):
        staged = Path(tmp) / "complete"
        build(Path(scratch), staged, args)
        staged.replace(args.out)


if __name__ == "__main__":
    main()
