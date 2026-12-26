"""Produce checked HRRR 80 m mass station forecasts for the primary six hours.

The raw forecasts are independent of observations and of other comparison
models. Keep only the station samples and provenance after checking the grids.
"""

import argparse
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from functools import partial
from pathlib import Path

import compare_generate as cg
import compare_inputs
import generate as g
import verify_breck as qa
from compare_ledger import station_indices
from generate import check


def check_output(grids, cycle, lead, output, stations):
    """Re-read the exact hashed ASCII cells independently of the solver arrays."""
    indices = station_indices(100)
    check(
        output["mesh_m"] == 100
        and output["input_height_m"] == 80
        and output["output_height_m"] == 10
        and qa.digest(output["config_sha256"])
        and output["indices"] == indices
        and stations.keys() == indices.keys(),
        "Invalid HRRR 80 m output or station identity",
    )
    fields = {}
    for key, suffix, maximum in (("speed", "vel", 280), ("direction", "ang", 360)):
        name = f"hrrr80_{cycle:%Y%m%d%H}_f{lead:02d}_{suffix}.asc"
        check(output[key + "_file"] == name, "Unexpected HRRR 80 m grid file")
        values = qa.read_asc(grids / name, output[key + "_sha256"], 400300, 4365000)
        check(0 <= min(values) <= max(values) <= maximum, "Invalid HRRR 80 m grid")
        fields[key] = values

    for sid, index in indices.items():
        mph, angle = stations[sid]["mph"], stations[sid]["from_deg_true"]
        speed = fields["speed"][index]
        # Allow for two decimal places in mph, one in degrees and six in ASC.
        check(0 <= mph < 280 and abs(speed - mph) <= 0.005001, "Wrong wind speed cell")
        if angle is None:
            check(speed <= 1, "Missing non-calm bearing")
        else:
            check(
                speed >= 1
                and 0 <= angle < 360
                and abs((angle - fields["direction"][index] + 180) % 360 - 180)
                <= 0.050001,
                "Wrong wind direction cell",
            )


def solve_hour(root, grids, cycle, indices, hour):
    lead = hour["lead"]
    try:
        field = cg.forcing("hrrr80", cycle, lead)
    except compare_inputs.FieldUnavailable:
        return {"lead": lead, "reason": "hrrr80_unavailable"}
    source = field[2]
    check(
        source["url"] == hour["source"]
        and source["valid_time"] == hour["valid_time"]
        and source["height_m_agl"] == 80
        and all(
            component["sha256"] != hour["input_grids"][key]["sha256"]
            for key, component in source["fields"].items()
        ),
        "Wrong HRRR file, valid hour or reused 10 m field",
    )
    output, stations = cg.mass_output(
        root, grids, cycle, lead, "hrrr80", field, indices
    )
    check_output(grids, cycle, lead, output, stations)
    return {
        "lead": lead,
        "valid_time": hour["valid_time"],
        "stations": stations,
        "source": source,
        "output": output,
    }


def build(data, root):
    primary, indices = cg.reference(data)
    cycle = qa.time(primary["cycle"])
    # reference() has verified both primary grids, contiguous leads and summaries.
    check(
        len(primary["hours"]) == 6 and indices == station_indices(100),
        "Invalid primary",
    )
    cg.prepare(data, root, primary)
    grids = root / "grids"
    grids.mkdir()
    solve = partial(solve_hour, root, grids, cycle, indices)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(solve, primary["hours"]))
    hours = [r for r in results if "stations" in r]
    gaps = [r for r in results if "reason" in r]
    if not hours:
        raise cg.NoOverlap("HRRR 80 m unavailable for every primary lead")
    signatures = {
        (h["output"]["speed_sha256"], h["output"]["direction_sha256"]) for h in hours
    }
    check(len(signatures) == len(hours), "Duplicate HRRR 80 m grids")
    generated = datetime.now(UTC)
    check(qa.time(primary["generated_at"]) <= generated, "Future primary timestamp")
    return {
        "cycle": primary["cycle"],
        "generated_at": g.stamp(generated),
        "primary_generated_at": primary["generated_at"],
        "workflow_run": primary["workflow_run"],
        "landscape_sha256": primary["landscape"]["sha256"],
        "windninja_image": primary["windninja_image"],
        "hours": hours,
        "gaps": gaps,
    }


def run(data, out):
    data, out = data.resolve(), out.resolve()
    public = data.parent if data.parent.name == "public" else data
    check(
        not out.is_relative_to(public) and not out.exists(),
        "Use a new private output file",
    )
    with tempfile.TemporaryDirectory() as work:
        report = build(data, Path(work))
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as staging:
        staged = Path(staging) / "mass80.json"
        g.write_json(staged, report)
        staged.replace(out)
    print(report["cycle"], len(report["hours"]), "HRRR 80 m mass hours", report["gaps"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        run(args.data, args.out)
    except cg.NoOverlap as exc:
        print(exc)
        raise SystemExit(75) from exc
