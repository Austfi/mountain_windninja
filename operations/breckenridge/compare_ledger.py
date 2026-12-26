"""Frozen 30-day Breckenridge experiment. Only the standard library is required.

Stage an observation-free, validated issue before publishing. Assign eligibility
only after the public push. Preserve the first release of each station/lead/cycle.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import UTC, datetime, timedelta
import gzip
import json
import os
from pathlib import Path

from compare_score import MODELS, evaluate
import station_verify as sv
from station_verify import HOUR, STATIONS, require, hour, iso, utc
import verify_breck as qa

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
    known = {(p["cycle"], p["lead"]) for p in (prior or {}).get("pairs", [])}
    needed = [
        h
        for h in source["hours"]
        if now < utc(h["valid_time"]) < end and start <= utc(h["valid_time"])
        and (source["cycle"], h["lead"]) not in known
    ]
    return "solve" if needed else "unchanged"


def assemble(data, extra, grids, now):
    """Check all source grids again and bind the six predictions into one issue."""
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
            and set(h["stations"]) == set(STATIONS)
            and set(h["sources"]) == set(TREATMENTS),
            "Source time or site mismatch",
        )
        for model, fields in h["sources"].items():
            require(
                fields["height_m_agl"] == (10 if model == "nbm" else 80)
                and fields["model"] == model
                and fields["cycle"] == mass["cycle"]
                and fields["valid_time"] == h["valid_time"]
                and fields["lead"] == lead
                and set(fields["fields"])
                == ({"WIND", "WDIR"} if model == "nbm" else {"UGRD", "VGRD"})
                and all(qa.digest(f["sha256"]) for f in fields["fields"].values()),
                "Invalid comparison provenance",
            )
        for model in ("hrrr80", "rrfs80"):
            out = h["outputs"][model]
            for quantity, suffix, maximum in (
                ("speed", "vel", 280),
                ("direction", "ang", 360),
            ):
                filename = (
                    f"{model}_{utc(extra['cycle']):%Y%m%d%H}_f{lead:02d}_{suffix}.asc"
                )
                require(out[quantity + "_file"] == filename, "Bad grid path")
                values = qa.read_asc(
                    grids / filename, out[quantity + "_sha256"], 400300, 4365000
                )
                require(
                    0 <= min(values) <= max(values) <= maximum, "Invalid trial grid"
                )
                for sid, info in mass["stations"].items():
                    point = h["stations"][sid][model]
                    v = values[info["index"]]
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
        for m in TREATMENTS:
            r[m] = sv.prediction(h["stations"][r["station"]][m])
        rows.append(r)
    return {
        "schema": SCHEMA,
        "cycle": mass["cycle"],
        "generated_at": extra["generated_at"],
        "gaps": extra["gaps"],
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
    k = {(p["station"], p["cycle"], p["lead"]) for p in prior["pairs"]}
    num = len(prior["issues"])
    added = []
    for p in issue["pairs"]:
        valid = utc(p["valid_time"])
        key = (p["station"], p["cycle"], p["lead"])
        require(
            p["cycle"] == issue["cycle"]
            and valid == utc(p["cycle"]) + p["lead"] * HOUR
            and p["station"] in STATIONS
            and all(sv.prediction(p[m]) for m in MODELS),
            "Invalid forecast record",
        )
        if key in k or not start <= valid < end or valid <= published:
            continue
        added.append(dict(p, kind="forecast", published_at=iso(published), issue=num))
        k.add(key)
    if added:
        require(
            all(
                {p["station"] for p in added if p["lead"] == lead} == set(STATIONS)
                for lead in {p["lead"] for p in added}
            ),
            "Incomplete issue",
        )
        provenance = {k: v for k, v in issue.items() if k != "pairs"}
        prior["issues"].append(dict(provenance, published_at=iso(published)))
        prior["pairs"].extend(added)
    return prior, bool(added)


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
    scores = evaluate(rows, feeds, now)
    phase = (
        "collecting"
        if now < end
        else ("settling" if now < end + SETTLE else "complete")
    )
    latest = {(p["valid_time"], p["station"]): p for p in rows}
    closed = max(0, int((min(hour(now), end) - start) // HOUR)) * len(STATIONS)
    have = sum(utc(t) + HOUR <= now for t, _ in latest)
    coverage = dict(
        expected=720 * len(STATIONS),
        closed=closed,
        issued=len(latest),
        missing_forecasts=closed - have,
        cycles=len({p["cycle"] for p in rows}),
    )
    last = ledger["issues"][-1]
    card = dict(
        schema=SCHEMA,
        generated_utc=iso(now),
        phase=phase,
        start_utc=iso(start),
        end_utc=iso(end),
        coverage=coverage,
        stations={k: v[0] for k, v in feeds.items()},
        scores=scores,
        last_issue={k: last[k] for k in ("cycle", "published_at", "gaps")},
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
    fields = ("observed", *MODELS)
    selected = {(r["station"], r["valid_time"], r["cycle"]) for r in chosen}
    with (root / "pairs.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                *labels,
                "flags",
                "selected",
                *[m + suffix for m in fields for suffix in ("_mph", "_from_deg")],
            ]
        )
        for r in ledger["pairs"]:
            writer.writerow(
                [
                    *[r[k] for k in labels],
                    "|".join(r["flags"]),
                    int((r["station"], r["valid_time"], r["cycle"]) in selected),
                    *[
                        (r[m] or {}).get(q)
                        for m in fields
                        for q in ("mph", "from_deg_true")
                    ],
                ]
            )
    with (root / "daily.csv").open("w", newline="") as f:
        import compare_score as cs
        from zoneinfo import ZoneInfo

        writer = csv.writer(f)
        stats = [
            "mae_mph",
            "bias_mph",
            "rmse_mph",
            "direction_mae_deg",
            "vector_rmse_mph",
            "delta_mae_mph",
            "hit",
            "miss",
            "false_alarm",
        ]
        writer.writerow(
            ["date_mountain", "site", "model", "n", "n_direction", "n_vector", *stats]
        )
        days = {}
        for r in chosen:
            day = utc(r["valid_time"]).astimezone(ZoneInfo("America/Denver")).date()
            days.setdefault(day, []).append(r)
        for day, rows in sorted(days.items()):
            for site in ("all", *STATIONS):
                score = cs._score(
                    [r for r in rows if site == "all" or r["station"] == site]
                )
                for m, metrics in score["models"].items():
                    writer.writerow(
                        [
                            day,
                            site,
                            m,
                            score["n"],
                            score["n_direction"],
                            score["n_vector"],
                            *[metrics[k] for k in stats],
                        ]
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
