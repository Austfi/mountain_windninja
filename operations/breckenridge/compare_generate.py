"""Run two additional WindNinja mass forecasts plus the NBM station benchmark.

The current paired forecast is an immutable reference for times, grid and terrain.
Missing upstream data omit the whole lead. Failed checks never yield a report.
"""

import argparse
import json
import math
import re
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
from rasterio.transform import from_origin

import compare_inputs
import generate as g
import verify_breck as qa
from generate import check

MASS = ("hrrr80", "rrfs80")
GRID = from_origin(g.CX - 5000, g.CY + 5000, 100, 100)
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


def forcing(model, cycle, lead):
    speed, direction, meta = compare_inputs.get_field(model, cycle, lead)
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


def solve_hour(root, grids, cycle, lead, indices):
    valid = cycle + lead * g.HOUR
    inputs = {}
    for model in ("nbm", *MASS):
        try:
            inputs[model] = forcing(model, cycle, lead)
        except compare_inputs.FieldUnavailable:
            return {"lead": lead, "reason": f"{model}_unavailable"}

    stations = {sid: {} for sid in indices}
    for sid, vector in g.station_forcing(*inputs["nbm"][:2], GRID).items():
        check(vector["index"] == indices[sid], "NBM sample uses a different cell")
        u, v = vector["u_mps"], vector["v_mps"]
        stations[sid]["nbm"] = sample(
            math.hypot(u, v) / 0.44704, math.degrees(math.atan2(-u, -v)) % 360
        )
    outputs = {}
    for model in MASS:
        t, mph, bearing, cfg, wall = g.solve(
            root, valid, *inputs[model][:2], False, input_height=80, tag=model
        )
        check(t == GRID and qa.digest(cfg) and wall == [], "Invalid 80 m mass run")
        valid_wind(mph, bearing, (100, 100), 280)
        outputs[model] = {"config_sha256": cfg}
        for key, suffix, field in (
            ("speed", "vel", mph),
            ("direction", "ang", bearing),
        ):
            filename = f"{model}_{cycle:%Y%m%d%H}_f{lead:02d}_{suffix}.asc"
            path = grids / filename
            g.ascii_grid(path, field, GRID)
            outputs[model][key + "_file"] = filename
            outputs[model][key + "_sha256"] = g.sha(path.read_bytes())
        for sid, index in indices.items():
            stations[sid][model] = sample(mph.flat[index], bearing.flat[index])
    check(
        all(set(row) == set(inputs) for row in stations.values()), "Incomplete samples"
    )
    return {
        "valid_time": g.stamp(valid),
        "lead": lead,
        "sources": {model: data[2] for model, data in inputs.items()},
        "stations": stations,
        "outputs": outputs,
    }


class NoOverlap(ValueError):
    """All required leads are still missing an upstream field."""


def build(data, root, grids):
    source, indices = reference(data)
    cycle = qa.time(source["cycle"])
    prepare(data, root, source)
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
        (r["speed_sha256"], r["direction_sha256"])
        for h in hours
        for r in h["outputs"].values()
    }
    check(len(signatures) == len(hours) * len(MASS), "Duplicate comparison grids")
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
