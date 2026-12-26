"""Frozen 30-day Breckenridge experiment. Only the standard library is required.

Stage an observation-free, validated issue before publishing. Assign eligibility
only after the public push. Preserve the first release of each station/lead/cycle.
"""

import argparse
import csv
import gzip
import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import compare_score as cs
import station_verify as sv
import verify_breck as qa
from compare_score import ALL_MODELS, EXPERIMENTS, MODELS, evaluate
from station_verify import HOUR, STATIONS, hour, iso, require, utc

WINDOW = 30 * 24 * HOUR
SETTLE = 36 * HOUR
TREATMENTS = ("hrrr80", "rrfs80", "nbm")
SCHEMA = 1


def now_utc():
    return datetime.now(UTC).replace(microsecond=0)


def read(path):
    return json.loads(path.read_bytes())


def archive(path):
    if path is None:
        return None
    data = json.loads(gzip.decompress(path.read_bytes()))
    require(
        data["schema"] == SCHEMA
        and utc(data["end_utc"]) == utc(data["start_utc"]) + WINDOW
        and isinstance(data["pairs"], list)
        and data["issues"],
        "Invalid trial ledger",
    )
    return data


def plan(prior, source, now):
    """Do not issue another forecast for cycles already completely covered."""
    if prior:
        end = utc(prior["end_utc"])
        if prior.get("phase") == "complete":
            return "complete"
        if now >= end:
            return "refresh"
    else:
        end = now + WINDOW
    if not source or source.get("replay") is not False:
        return "unavailable"
    if not timedelta(0) <= now - utc(source["generated_at"]) < timedelta(minutes=86):
        return "unavailable"
    start = utc(prior["start_utc"]) if prior else now
    known = {
        (p["cycle"], p["lead"])
        for p in (prior or {}).get("pairs", [])
        if all(m in p for m in EXPERIMENTS)
    }
    needed = [
        h
        for h in source["hours"]
        if now < utc(h["valid_time"]) < end
        and start <= utc(h["valid_time"])
        and (source["cycle"], h["lead"]) not in known
    ]
    return "solve" if needed else "unchanged"


def verify_inputs(h, cycle):
    """Reject mismatched runs, partial stations and silent substitutions."""
    keys = set(h["sources"])
    missing = h["experiment_gaps"]
    require(
        set(TREATMENTS) <= keys <= set(TREATMENTS + EXPERIMENTS)
        and set(missing) == set(EXPERIMENTS) - keys
        and all(v in ("invalid", "unavailable") for v in missing.values())
        and set(h["outputs"]) == keys - {"nbm"}
        and all(set(p) == keys for p in h["stations"].values()),
        "Incomplete comparison inputs",
    )
    anchor = h["sources"]["hrrr80"]
    for model, fields in h["sources"].items():
        names = {"WIND", "WDIR"} if model == "nbm" else {"UGRD", "VGRD"}
        if model == "hrrr80_50":
            require(fields == dict(anchor, model=model), "50 m forcing changed")
        if model == "hrrr_profile":
            names = {"HGT_surface"} | {
                f"{key}_{level}"
                for level in (650, 625, 600)
                for key in ("HGT", "UGRD", "VGRD")
            }
            require(
                fields["anchor"] == "hrrr80"
                and fields["method"] == "dem80-linear-650-625-600-v1"
                and fields["url"] == anchor["url"].replace(".wrfsfcf", ".wrfprsf")
                and fields["url"] != anchor["url"]
                and sv.finite(fields["held_native_frac"], 1)
                and fields["held_native_frac"] < 1
                and sv.finite(fields["capped_frac"], 1)
                and sv.finite(fields["capped_max_m"], 5000),
                "Invalid HRRR profile",
            )
        require(
            fields["height_m_agl"] == (10 if model == "nbm" else 80)
            and fields["model"] == model
            and fields["cycle"] == cycle
            and fields["valid_time"] == h["valid_time"]
            and fields["lead"] == h["lead"]
            and set(fields["fields"]) == names,
            "Invalid comparison provenance",
        )
        for f in fields["fields"].values():
            a, b = f["byte_range"]
            require(
                type(a) is int
                and type(b) is int
                and 0 <= a < b
                and f["grid_relative"] is (model != "nbm")
                and qa.digest(f["sha256"]),
                "Invalid GRIB provenance",
            )


def station_indices(mesh):
    side = 10000 // mesh
    return {
        sid: int((4375000 - y) // mesh) * side + int((x - 400300) // mesh)
        for sid, (x, y, _) in qa.STATIONS.items()
    }


def assemble(data, extra, grids, now):
    """Check all source grids again and bind all predictions into one issue."""
    mass, foam = qa.verify_pair(data, persist=False)
    reference = read(data / "files/provenance.json")
    cfd = read(data / "momentum/files/provenance.json")
    require(
        extra["schema"] == SCHEMA
        and extra["hours"]
        and all(
            extra[k] == reference[k]
            for k in (
                "cycle",
                "workflow_run",
                "commit",
                "windninja_image",
                "windninja_version",
            )
        )
        and extra["landscape_sha256"] == mass["landscape_sha256"]
        and utc(mass["generated_at"]) <= utc(extra["generated_at"]) <= now,
        "Unpaired reference or timestamp",
    )
    base = sv.pair_models(mass, foam, now, now)
    source = {h["lead"]: h for h in reference["hours"]}
    momentum = {h["lead"]: h for h in cfd["hours"]}
    candidates = {h["lead"]: h for h in extra["hours"]}
    seen = list(candidates) + [g["lead"] for g in extra["gaps"]]
    require(
        len(candidates) == len(extra["hours"]) and sorted(seen) == sorted(source),
        "Lead mismatch",
    )
    rows = []
    for lead, h in candidates.items():
        origin = source[lead]
        require(
            h["valid_time"] == origin["valid_time"]
            and set(h["stations"]) == set(STATIONS),
            "Source time or site mismatch",
        )
        verify_inputs(h, mass["cycle"])
        for model, out in h["outputs"].items():
            mesh = 50 if model == "hrrr80_50" else 100
            indices = station_indices(mesh)
            require(
                out["mesh_m"] == mesh
                and out["indices"] == indices
                and out["input_height_m"] == 80
                and out["output_height_m"] == 10
                and qa.digest(out["config_sha256"]),
                "Comparison grid metadata mismatch",
            )
            for quantity, suffix, maximum in (
                ("speed", "vel", 280),
                ("direction", "ang", 360),
            ):
                filename = (
                    f"{model}_{utc(extra['cycle']):%Y%m%d%H}_f{lead:02d}_{suffix}.asc"
                )
                require(out[quantity + "_file"] == filename, "Bad grid path")
                values = qa.read_asc(
                    grids / filename,
                    out[quantity + "_sha256"],
                    400300,
                    4365000,
                    mesh_m=mesh,
                )
                require(
                    0 <= min(values) <= max(values) <= maximum, "Invalid trial grid"
                )
                for sid, index in indices.items():
                    point = h["stations"][sid][model]
                    v = values[index]
                    if quantity == "speed":
                        require(abs(v - point["mph"]) < 0.0051, "Wrong wind speed cell")
                    elif point["from_deg_true"] is not None:
                        require(
                            abs((point["from_deg_true"] - v + 180) % 360 - 180) < 0.051,
                            "Wrong bearing cell",
                        )
        h["primary"] = {
            key: origin[key]
            for key in (
                "source",
                "input_grids",
                "speed_sha256",
                "direction_sha256",
                "config_sha256",
            )
        }
        h["momentum"] = {
            key: momentum[lead][key]
            for key in (
                "speed_sha256",
                "direction_sha256",
                "config_sha256",
                "ground_wall",
            )
        }
    for r in base:
        h = candidates.get(r["lead"])
        if h is None:
            continue
        del r["published_at"], r["kind"]
        for m in h["sources"]:
            r[m] = sv.prediction(h["stations"][r["station"]][m])
        rows.append(r)
    return {
        "schema": SCHEMA,
        "cycle": mass["cycle"],
        "generated_at": extra["generated_at"],
        "gaps": extra["gaps"],
        "experiment_gaps": [
            {"lead": h["lead"], **h["experiment_gaps"]}
            for h in candidates.values()
            if h["experiment_gaps"]
        ],
        "pairs": rows,
        "provenance": extra,
        "experiment_commit": os.environ.get("GITHUB_SHA"),
        "experiment_run": os.environ.get("GITHUB_RUN_ID"),
        "primary_generated_at": mass["generated_at"],
        "stations": mass["stations"],
    }


def add_issue(prior, issue, published, now):
    require(
        issue["schema"] == SCHEMA
        and utc(issue["cycle"]) <= utc(issue["generated_at"]) <= published <= now,
        "Invalid trial publication",
    )
    future = [
        utc(p["valid_time"]) for p in issue["pairs"] if utc(p["valid_time"]) > published
    ]
    if not prior:
        require(future, "First issue requires at least one future hour")
        start = min(future)
        prior = dict(
            schema=SCHEMA,
            start_utc=iso(start),
            end_utc=iso(start + WINDOW),
            issues=[],
            pairs=[],
        )
    start, end = utc(prior["start_utc"]), utc(prior["end_utc"])

    def key(p):
        return (p["station"], p["cycle"], p["lead"])

    known = {key(p): p for p in prior["pairs"]}
    incompatible = {
        p["lead"]
        for p in issue["pairs"]
        if key(p) in known and any(known[key(p)][m] != p[m] for m in MODELS)
    }
    num = len(prior["issues"])
    stamp = iso(published)
    additions, replacements = [], []
    seen = set()
    for p in issue["pairs"]:
        valid = utc(p["valid_time"])
        arms = [m for m in EXPERIMENTS if m in p]
        require(
            p["cycle"] == issue["cycle"]
            and valid == utc(p["cycle"]) + p["lead"] * HOUR
            and p["station"] in STATIONS
            and key(p) not in seen
            and all(sv.prediction(p[m]) for m in (*MODELS, *arms)),
            "Invalid forecast record",
        )
        seen.add(key(p))
        if not start <= valid < end or valid <= published:
            continue
        old = known.get(key(p))
        if old is None:
            row = dict(p, kind="forecast", published_at=stamp, issue=num)
            additions.append(row)
        else:
            # A retry may supply a missing experiment before the hour starts.
            # Never revise the original issue, reuse a changed control, or
            # transfer an old publication timestamp to a later forecast.
            new = [m for m in arms if m not in old]
            if not new or p["lead"] in incompatible:
                continue
            require(utc(old["published_at"]) <= published, "Nonmonotonic retry")
            row = dict(old, **{m: p[m] for m in new})
            arms = new
            replacements.append((old, row))
        if arms:
            for label, value in (("arm_published_at", stamp), ("arm_issue", num)):
                row[label] = {**row.get(label, {}), **{m: value for m in arms}}
            if all(m in row for m in EXPERIMENTS):
                row["experimental_published_at"] = max(row["arm_published_at"].values())
    changed = additions + [row for _, row in replacements]
    if changed:
        for lead in {p["lead"] for p in changed}:
            group = [p for p in changed if p["lead"] == lead]
            require(
                {p["station"] for p in group} == set(STATIONS)
                and all(
                    sum(p.get("arm_issue", {}).get(m) == num for p in group)
                    in (0, len(STATIONS))
                    for m in EXPERIMENTS
                ),
                "Incomplete issue",
            )
        provenance = {k: v for k, v in issue.items() if k != "pairs"}
        prior["issues"].append(dict(provenance, published_at=stamp))
        for old, row in replacements:
            old.update(row)
        prior["pairs"].extend(additions)
    return prior, bool(changed)


def validate_arms(p, issues):
    arms = {m for m in EXPERIMENTS if m in p}
    stamps, refs = p.get("arm_published_at", {}), p.get("arm_issue", {})
    require(set(stamps) == set(refs) == arms, "Missing experiment release")
    for m in arms:
        i = refs[m]
        require(
            type(i) is int
            and p["issue"] <= i < len(issues)
            and issues[i]["cycle"] == p["cycle"]
            and stamps[m] == issues[i]["published_at"]
            and utc(p["published_at"]) <= utc(stamps[m]) < utc(p["valid_time"])
            and sv.prediction(p[m]),
            "Unverified experiment release",
        )
    expected = max(stamps.values()) if len(arms) == len(EXPERIMENTS) else None
    require(
        p.get("experimental_published_at") == expected, "Invalid common release time"
    )


def update(ledger, feeds, now, status):
    start, end = utc(ledger["start_utc"]), utc(ledger["end_utc"])
    require(end == start + WINDOW and ledger["issues"], "Invalid experiment dates")
    rows = ledger["pairs"]
    rows.sort(key=lambda r: (r["valid_time"], r["cycle"], r["station"]))
    require(
        all(
            start <= utc(p["valid_time"]) < end
            and utc(p["published_at"]) < utc(p["valid_time"])
            and p["published_at"] == ledger["issues"][p["issue"]]["published_at"]
            and p["cycle"] == ledger["issues"][p["issue"]]["cycle"]
            for p in rows
        ),
        "Damaged experiment archive",
    )
    for p in rows:
        validate_arms(p, ledger["issues"])
    scores = evaluate(rows, feeds, now)
    phase = (
        "collecting"
        if now < end
        else ("settling" if now < end + SETTLE else "complete")
    )
    latest = {(p["valid_time"], p["station"]): p for p in rows}
    closed = max(0, int((min(hour(now), end) - start) // HOUR)) * len(STATIONS)

    def coverage(selected):
        return dict(
            expected=720 * len(STATIONS),
            closed=closed,
            issued=len(selected),
            missing_forecasts=closed - sum(utc(t) + HOUR <= now for t, _ in selected),
            cycles=len({p["cycle"] for p in selected.values()}),
        )

    experimental = {
        (p["valid_time"], p["station"]): p for p in rows if p["selected_experimental"]
    }
    arm_coverage = {}
    for m in EXPERIMENTS:
        selected = {(p["valid_time"], p["station"]): p for p in rows if m in p}
        arm_coverage[m] = dict(
            issued=len(selected),
            matched=sum(p["status"] == "matched" for p in selected.values()),
        )
    common = [p for p in rows if p.get("experimental_published_at")]
    exp_cov = dict(
        coverage(experimental),
        first_valid_utc=min((p["valid_time"] for p in common), default=None),
        first_published_utc=min(
            (p["experimental_published_at"] for p in common), default=None
        ),
    )
    last = ledger["issues"][-1]
    card = dict(
        schema=SCHEMA,
        generated_utc=iso(now),
        phase=phase,
        start_utc=iso(start),
        end_utc=iso(end),
        coverage=coverage(latest),
        experimental_coverage=exp_cov,
        arm_coverage=arm_coverage,
        experimental_pairs=list(experimental.values())[-90:],
        stations={k: v[0] for k, v in feeds.items()},
        scores=scores,
        last_issue={k: last[k] for k in ("cycle", "published_at", "gaps")},
        experiment_gaps=last.get("experiment_gaps", []),
        last_attempt=dict(status=status, at=iso(now)),
        pairs=list(latest.values())[-90:],
    )
    ledger.update(phase=phase, generated_utc=iso(now))
    return card, list(latest.values())


def save(root, ledger, card, chosen):
    root.mkdir(parents=True, exist_ok=True)
    sv.write_report(root / "scorecard.json", card)
    (root / "ledger.json.gz").write_bytes(
        gzip.compress(
            json.dumps(ledger, allow_nan=False, separators=(",", ":")).encode(),
            compresslevel=5,
            mtime=0,
        )
    )
    labels = [
        "station",
        "cycle",
        "lead",
        "valid_time",
        "published_at",
        "status",
        "reason",
    ]
    fields = ("observed", *ALL_MODELS)
    selected = {(r["station"], r["valid_time"], r["cycle"]) for r in chosen}
    with (root / "pairs.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                *labels,
                "flags",
                "selected",
                "selected_experimental",
                "experimental_published_at",
                *[m + "_published_at" for m in EXPERIMENTS],
                *[m + suffix for m in fields for suffix in ("_mph", "_from_deg")],
            ]
        )
        for r in ledger["pairs"]:
            writer.writerow(
                [
                    *[r[k] for k in labels],
                    "|".join(r["flags"]),
                    int((r["station"], r["valid_time"], r["cycle"]) in selected),
                    int(r["selected_experimental"]),
                    r.get("experimental_published_at"),
                    *[r.get("arm_published_at", {}).get(m) for m in EXPERIMENTS],
                    *[
                        (r.get(m) or {}).get(q)
                        for m in fields
                        for q in ("mph", "from_deg_true")
                    ],
                ]
            )
    daily(root / "daily.csv", chosen, MODELS, cs.CONTROL)
    daily(
        root / "daily_experimental.csv",
        [r for r in ledger["pairs"] if r["selected_experimental"]],
        ALL_MODELS,
        cs.EXPERIMENT_CONTROL,
    )
    regimes(root / "regimes.csv", card["scores"])


STATS = (
    "mae_mph",
    "bias_mph",
    "rmse_mph",
    "direction_mae_deg",
    "vector_rmse_mph",
    "delta_mae_mph",
    "hit",
    "miss",
    "false_alarm",
)
COLUMNS = ("site", "model", "n", "n_direction", "n_vector", *STATS)


def write_metrics(writer, prefix, site, score):
    for m, metrics in score["models"].items():
        writer.writerow(
            [
                *prefix,
                site,
                m,
                score["n"],
                score["n_direction"],
                score["n_vector"],
                *[metrics[k] for k in STATS],
            ]
        )


def daily(path, chosen, models, control):
    from zoneinfo import ZoneInfo

    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date_mountain", *COLUMNS])
        days = {}
        for r in chosen:
            day = utc(r["valid_time"]).astimezone(ZoneInfo("America/Denver")).date()
            days.setdefault(day, []).append(r)
        for day, rows in sorted(days.items()):
            for site in ("all", *STATIONS):
                score = cs._score(
                    [r for r in rows if site == "all" or r["station"] == site],
                    models=models,
                    control=control,
                )
                write_metrics(writer, [day], site, score)


def regimes(path, scores):
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["cohort", "control", "observed_speed_mph", "observed_from", *COLUMNS]
        )
        for cohort, control, groups in (
            ("original", cs.CONTROL, scores),
            ("experimental", cs.EXPERIMENT_CONTROL, scores["experimental"]),
        ):
            for site in ("all", *STATIONS):
                s = groups[site]
                write_metrics(
                    writer, [cohort, control, "all", "all"], site, s["overall"]
                )
                for speed, group in s["by_speed"].items():
                    write_metrics(writer, [cohort, control, speed, "all"], site, group)
                for sector, group in s["by_direction"].items():
                    write_metrics(writer, [cohort, control, "all", sector], site, group)
                for speed, sectors in s["by_speed_direction"].items():
                    for sector, group in sectors.items():
                        write_metrics(
                            writer, [cohort, control, speed, sector], site, group
                        )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=["plan", "assemble", "report"])
    for option in [
        "prior",
        "issue",
        "data",
        "grids",
        "extra",
        "out",
        "observations-dir",
    ]:
        p.add_argument("--" + option, type=Path)
    p.add_argument("--published-at", type=utc)
    p.add_argument(
        "--status", choices=["refresh", "unavailable", "unchanged"], default="refresh"
    )
    args = p.parse_args()
    prior = archive(args.prior)
    if args.mode == "plan":
        print(
            plan(
                prior,
                read(args.data / "summary.json") if args.data else None,
                now_utc(),
            )
        )
        return
    if args.mode == "assemble":
        issue = assemble(args.data, read(args.extra), args.grids, now_utc())
        sv.write_report(args.out, issue)
        return
    if args.issue:
        prior, added = add_issue(prior, read(args.issue), args.published_at, now_utc())
        args.status = "published" if added else "unchanged"
    require(prior, "No published comparison exists yet")
    with ThreadPoolExecutor(max_workers=3) as pool:
        feeds = dict(
            zip(
                STATIONS,
                pool.map(lambda sid: sv.retrieve(sid, args.observations_dir), STATIONS),
            )
        )
    card, chosen = update(prior, feeds, now_utc(), args.status)
    save(args.out, prior, card, chosen)
    print(
        json.dumps(
            {k: card[k] for k in ("coverage", "last_issue", "phase", "last_attempt")}
        )
    )
    print("Matched hours:", card["scores"]["all"]["overall"]["n"])


if __name__ == "__main__":
    main()
