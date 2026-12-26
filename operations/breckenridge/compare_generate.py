"""Run four WindNinja mass comparisons plus the NBM station benchmark.

The primary forecast fixes the times, geographic footprint and landscape.
Missing core inputs omit the lead. The two experimental runs can fail
independently without eliminating a matched six-model forecast.
"""

import argparse
import json
import math
import re
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import requests
from rasterio.transform import from_origin

import compare_inputs
import compare_profile
import generate as g
import verify_breck as qa
from generate import check

MASS = ("hrrr80", "rrfs80")
EXPERIMENTS = ("hrrr80_50", "hrrr_profile")
GRID = from_origin(g.CX - 5000, g.CY + 5000, 100, 100)
FINE_GRID = from_origin(g.CX - 5000, g.CY + 5000, 50, 50)
SCM = "f1ec520882ae50a08e5a3b251311aa7314e12443"


def reference(data):
    mass, foam = qa.verify_pair(data, persist=False)
    for root, expected in ((data, mass), (data / "momentum", foam)):
        check(
            json.loads((root / "summary.json").read_text()) == expected,
            "Published station summary differs from the verified grids",
        )
    source = json.loads((data / "files/provenance.json").read_text())
    check(
        source["x0"] == GRID.c
        and source["y0"] == GRID.f - 10000
        and source["windninja_image"] == g.IMAGE
        and source["upstream_commit"] == SCM
        and source["height_reference"] == "above vegetation",
        "Incompatible reference grid, image or height",
    )
    check(
        re.fullmatch(r"[1-9][0-9]*", source["workflow_run"])
        and re.fullmatch(r"[0-9a-f]{40}", source["commit"]),
        "Invalid reference workflow or commit",
    )
    indices = {}
    for sid, (x, y, _) in qa.STATIONS.items():
        col, row = ~GRID * (x, y)
        index = int(row) * 100 + int(col)
        check(
            index == mass["stations"][sid]["index"] == foam["stations"][sid]["index"],
            "Station cell mismatch",
        )
        indices[sid] = index
    return source, indices


def prepare(data, root, source):
    subprocess.run(["docker", "pull", g.IMAGE], check=True, timeout=420)
    version = subprocess.check_output(
        ["docker", "run", "--rm", g.IMAGE, "WindNinja_cli", "--version"],
        timeout=60,
        text=True,
    ).splitlines()
    check(
        "WindNinja version: 4.0.0" in version and f"SCM version: {SCM}" in version,
        "WindNinja CLI version mismatch",
    )
    # The primary TIFF contains slope/aspect bands whose last bits can differ
    # between CPUs. Copy its exact bytes so the matched inputs are reproducible.
    path = root / "landscape.tif"
    published = data / "files" / "landscape.tif"
    check(not published.is_symlink(), "Unexpected landscape symlink")
    if published.exists():
        raw = published.read_bytes()
        check(
            raw and g.sha(raw) == source["landscape"]["sha256"],
            "Published landscape checksum mismatch",
        )
        path.write_bytes(raw)
        return

    # Legacy snapshots did not retain the TIFF. Rebuild once and require an
    # exact match, including the original 3DEP source and ground roughness.
    _, dem = g.terrain(root)
    check(dem == source["terrain"], "USGS elevation source changed")
    landscape = g.build_landscape(root / "breck.tif", path)
    check(
        g.sha(path.read_bytes()) == landscape["sha256"] == source["landscape"]["sha256"]
        and landscape["z0_sha256"] == source["landscape"]["z0_sha256"],
        "Landscape or roughness differs from paired forecast",
    )


def valid_wind(speed, direction, shape, maximum):
    check(
        speed.shape == direction.shape == shape
        and np.isfinite(speed).all()
        and np.isfinite(direction).all()
        and 0 <= speed.min() <= speed.max() < maximum
        and speed.max() > 0
        and 0 <= direction.min() <= direction.max() <= 360,
        "Invalid wind field",
    )


def forcing(model, cycle, lead, native=None):
    kwargs = {"native": native} if native is not None else {}
    speed, direction, meta = compare_inputs.get_field(model, cycle, lead, **kwargs)
    valid_wind(speed, direction, (482, 482), 120)
    expected = {
        "model": model,
        "cycle": g.stamp(cycle),
        "lead": lead,
        "valid_time": g.stamp(cycle + lead * g.HOUR),
        "height_m_agl": 80 if model in MASS else 10,
        "url": compare_inputs.source_url(model, cycle, lead),
    }
    check(
        all(meta.get(k) == v for k, v in expected.items())
        and type(meta["lead"]) is int,
        "Wrong forcing source, level or time",
    )
    fields = meta["fields"]
    keys = ("UGRD", "VGRD") if model in MASS else ("WIND", "WDIR")
    check(set(fields) == set(keys), "Missing wind components")
    parts = {}
    for key in keys:
        item = fields[key]
        a, b = item["byte_range"]
        check(
            type(a) is int
            and type(b) is int
            and 0 <= a < b
            and qa.digest(item["sha256"])
            and item["grid_relative"] is (model in MASS),
            "Invalid component provenance",
        )
        parts[key] = {k: item[k] for k in ("sha256", "byte_range", "grid_relative")}
    return speed, direction, dict(**expected, fields=parts)


def sample(speed, bearing):
    check(
        math.isfinite(speed) and 0 <= speed < 280 and math.isfinite(bearing),
        "Invalid sample",
    )
    return {
        "mph": round(float(speed), 2),
        "from_deg_true": round(float(bearing), 1) % 360 if speed >= 1 else None,
    }


def experimental_forcing(model, cycle, lead, root, native, anchor):
    speed, direction, meta = anchor
    if model == "hrrr80_50":
        # Change the computational mesh only. Do not resample the HRRR input.
        return speed, direction, dict(meta, model=model)
    check(model == "hrrr_profile", "Unknown experiment")
    s, d, source = compare_profile.get_field(
        cycle, lead, root / "landscape.tif", native, anchor
    )
    valid_wind(s, d, (482, 482), 120)
    check(
        source["model"] == model
        and source["anchor"] == "hrrr80"
        and source["method"] == compare_profile.METHOD
        and source["url"] == meta["url"].replace("wrfsfcf", "wrfprsf")
        and all(
            source[k] == meta[k]
            for k in ("cycle", "lead", "valid_time", "height_m_agl")
        )
        and type(source["lead"]) is int,
        "Incompatible HRRR profile",
    )
    check(
        not (np.array_equal(s, speed) and np.array_equal(d, direction)),
        "No HRRR height adjustment",
    )
    return s, d, source


def mass_output(root, grids, cycle, lead, model, field, primary_indices):
    valid = cycle + lead * g.HOUR
    expected = FINE_GRID if model == "hrrr80_50" else GRID
    mesh = int(expected.a)
    side = 10000 // mesh
    t, mph, bearing, cfg, wall = g.solve(
        root, valid, *field[:2], False, input_height=80, tag=model
    )
    check(t == expected and qa.digest(cfg) and wall == [], "Invalid 80 m mass run")
    valid_wind(mph, bearing, (side, side), 280)
    indices = {}
    points = {}
    for sid, (x, y, _) in qa.STATIONS.items():
        col, row = ~t * (x, y)
        check(0 <= col < side and 0 <= row < side, "Station outside grid")
        index = int(row) * side + int(col)
        indices[sid] = index
        points[sid] = sample(mph.flat[index], bearing.flat[index])
    if mesh == 100:
        check(indices == primary_indices, "Station sample differs from primary grid")
    out = {
        "config_sha256": cfg,
        "mesh_m": mesh,
        "indices": indices,
        "input_height_m": 80,
        "output_height_m": 10,
    }
    for key, suffix, values in (("speed", "vel", mph), ("direction", "ang", bearing)):
        filename = f"{model}_{cycle:%Y%m%d%H}_f{lead:02d}_{suffix}.asc"
        path = grids / filename
        g.ascii_grid(path, values, t)
        out[key + "_file"] = filename
        out[key + "_sha256"] = g.sha(path.read_bytes())
    return out, points


def wait_for_rrfs(cycle, hours):
    """Probe an upcoming lead once per batch. Only a 404 suggests a late file."""
    if cycle.hour in (0, 12):
        return  # The comparison workflow already waits for these slower cycles.
    cutoff = datetime.now(UTC) + timedelta(minutes=3)
    lead = min(
        (h["lead"] for h in hours if cycle + h["lead"] * g.HOUR > cutoff),
        default=None,
    )
    if lead is None:
        return
    url = compare_inputs.source_url("rrfs80", cycle, lead) + ".idx"
    label = f"RRFS {g.stamp(cycle)} f{lead:02d} inventory"
    # At most three 30-second sleeps. The normal download and GRIB checks
    # still run for every lead, even when this advisory probe fails.
    for attempt in range(4):
        try:
            with requests.get(url, stream=True, timeout=4) as response:
                status = response.status_code
        except requests.RequestException as exc:
            print(f"{label} probe failed ({type(exc).__name__})")
            return
        if status != 404 or attempt == 3:
            print(f"{label} HTTP {status}, proceeding with field checks")
            return
        print(f"{label} HTTP 404, retrying in 30 seconds")
        time.sleep(30)


def solve_hour(root, grids, cycle, lead, indices):
    valid = cycle + lead * g.HOUR
    inputs = {}
    native = {}
    for model in ("nbm", *MASS):
        try:
            inputs[model] = forcing(
                model, cycle, lead, native if model == "hrrr80" else None
            )
        except compare_inputs.FieldUnavailable as exc:
            # Classify the cause without exposing URLs, response bodies or tokens.
            message = str(exc)
            http = re.match(r"HTTP [0-9]{3}\b", message)
            if http:
                reason = http[0]
            elif message.startswith("Missing "):
                reason = "missing inventory field"
            else:
                reason = "download failed"
            print(
                f"::warning::{model} {g.stamp(cycle)} f{lead:02d} unavailable ({reason})"
            )
            return {"lead": lead, "reason": f"{model}_unavailable"}
        except Exception as exc:
            exc.add_note(f"Checking {model} {g.stamp(cycle)} f{lead:02d} input")
            raise

    stations = {sid: {} for sid in indices}
    for sid, vector in g.station_forcing(*inputs["nbm"][:2], GRID).items():
        check(vector["index"] == indices[sid], "NBM sample uses a different cell")
        u, v = vector["u_mps"], vector["v_mps"]
        stations[sid]["nbm"] = sample(
            math.hypot(u, v) / 0.44704, math.degrees(math.atan2(-u, -v)) % 360
        )
    outputs = {}
    experiment_gaps = {}
    for model in (*MASS, *EXPERIMENTS):
        try:
            field = (
                inputs[model]
                if model in MASS
                else experimental_forcing(
                    model, cycle, lead, root, native, inputs["hrrr80"]
                )
            )
            output, samples = mass_output(
                root, grids, cycle, lead, model, field, indices
            )
        except Exception as exc:
            if model in MASS:
                raise
            # A failed optional forecast never supplies partial samples, and
            # never replaces actual pressure data with the baseline surface run.
            reason = (
                "unavailable"
                if isinstance(exc, compare_inputs.FieldUnavailable)
                else "invalid"
            )
            experiment_gaps[model] = reason
            print(f"::warning::{model} f{lead:02d} {reason} ({type(exc).__name__})")
            continue
        inputs[model] = field
        outputs[model] = output
        for sid, point in samples.items():
            stations[sid][model] = point
    check(
        all(set(row) == set(inputs) for row in stations.values()), "Incomplete samples"
    )
    return {
        "valid_time": g.stamp(valid),
        "lead": lead,
        "sources": {model: data[2] for model, data in inputs.items()},
        "stations": stations,
        "outputs": outputs,
        "experiment_gaps": experiment_gaps,
    }


class NoOverlap(ValueError):
    """All required leads are still missing an upstream field."""


def build(data, root, grids):
    source, indices = reference(data)
    cycle = qa.time(source["cycle"])
    prepare(data, root, source)
    wait_for_rrfs(cycle, source["hours"])
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [
            pool.submit(solve_hour, root, grids, cycle, hour["lead"], indices)
            for hour in source["hours"]
        ]
        try:
            results = [job.result() for job in jobs]
        except Exception:
            for job in jobs:
                job.cancel()
            raise
    hours = [r for r in results if "stations" in r]
    gaps = [r for r in results if "reason" in r]
    if not hours:
        raise NoOverlap(f"No complete comparison hours from upstream forecasts: {gaps}")
    signatures = {
        (h["outputs"][model]["speed_sha256"], h["outputs"][model]["direction_sha256"])
        for h in hours
        for model in MASS
    }
    check(len(signatures) == len(hours) * len(MASS), "Duplicate comparison grids")
    for h in hours:
        for model in EXPERIMENTS:
            out = h["outputs"].get(model)
            if out is None:
                continue
            key = (out["speed_sha256"], out["direction_sha256"])
            if key in signatures:
                print(
                    f"::warning::{model} f{h['lead']:02d} duplicates a comparison grid"
                )
                h["experiment_gaps"][model] = "invalid"
                del h["sources"][model], h["outputs"][model]
                for row in h["stations"].values():
                    del row[model]
            else:
                signatures.add(key)
    # Preserve only the verified artifacts. Drop partially written optional
    # experiments and any duplicate experiments before leaving staging.
    for h in hours:
        for model in h["experiment_gaps"]:
            stem = f"{model}_{cycle:%Y%m%d%H}_f{h['lead']:02d}"
            for suffix in ("vel", "ang"):
                for ext in ("asc", "prj"):
                    (grids / f"{stem}_{suffix}.{ext}").unlink(missing_ok=True)
    return {
        "schema": 1,
        "cycle": g.stamp(cycle),
        "generated_at": g.stamp(datetime.now(UTC)),
        "workflow_run": source["workflow_run"],
        "commit": source["commit"],
        "landscape_sha256": source["landscape"]["sha256"],
        "windninja_image": g.IMAGE,
        "windninja_version": "4.0.0",
        "hours": hours,
        "gaps": gaps,
    }


def run(data, out, grids=None):
    data, out = data.resolve(), out.resolve()
    grids = grids.resolve() if grids is not None else None
    check(
        not out.is_relative_to(data) and not out.exists(),
        "Use a new output file outside --data",
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    if grids is not None:
        check(
            not grids.is_relative_to(data)
            and not out.is_relative_to(grids)
            and (not grids.exists() or not any(grids.iterdir())),
            "Use a separate empty staging directory for grids",
        )
        grids.parent.mkdir(parents=True, exist_ok=True)
    with (
        tempfile.TemporaryDirectory() as work,
        tempfile.TemporaryDirectory(dir=out.parent) as staging,
        tempfile.TemporaryDirectory(dir=grids.parent if grids else work) as artifacts,
    ):
        files = Path(artifacts) / "grids"
        files.mkdir()
        report = build(data, Path(work), files)
        staged = Path(staging) / "compare.json"
        g.write_json(staged, report)
        if grids is not None:
            files.replace(grids)
        staged.replace(out)
    print(
        report["cycle"],
        len(report["hours"]),
        "complete comparison hours",
        report["gaps"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--grids", type=Path)
    args = parser.parse_args()
    try:
        run(args.data, args.out, args.grids)
    except NoOverlap as exc:
        print(exc)
        raise SystemExit(75) from exc
