"""Freeze HRRR 80 m mass station pairs, then verify the published pairs unchanged."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import json
from pathlib import Path

import compare_score as cs
import mass80_model as model
import station_verify as sv
from station_verify import HOUR, STATIONS, hour, iso, require, utc

MODELS = ("raw", "corrected")
BAD_WIND = (cs.ZERO, "gust_below_speed", "missing_or_invalid_gust")


def recent_inputs(feed, frozen):
    """Keep only closed buckets actually in hand at the pre-publication cutoff."""
    (meta, rows, bad), fetched, observed, failure = cs._snapshot(feed, frozen)
    result = {"hours": [], "status": failure or meta["status"]}
    if failure or meta["status"] != "current":
        return result
    result.update(fetched=iso(fetched), observed=iso(observed))
    samples = []
    for dt, r in rows.items():
        if dt in bad or dt > observed or dt + HOUR > fetched or dt < frozen - 4 * HOUR:
            continue
        speed, gust, angle = (r.get(k) for k in ("wind_speed", "wind_gust", "wind_direction"))
        if (
            sv.finite(speed, sv.MAX_OBS_MPH)
            and sv.finite(gust, sv.MAX_OBS_MPH)
            and 0 < gust >= speed
        ):
            samples.append(
                {
                    "time": dt,
                    "mph": speed,
                    "gust": gust,
                    "from_deg_true": angle % 360 if sv.finite(angle, 360) and speed else None,
                }
            )
    result["hours"] = [dict(r, time=iso(r["time"])) for r in model.usable_hours(samples, frozen)]
    return result


def checked_inputs(meta, frozen):
    rows = [dict(row, time=utc(row["time"])) for row in meta["hours"]]
    if rows:
        fetched, observed = utc(meta["fetched"]), utc(meta["observed"])
        require(
            meta["status"] == "current"
            and observed <= fetched <= frozen
            and all(
                r["time"] <= observed
                and r["time"] + HOUR <= fetched
                and sv.finite(r["mph"], sv.MAX_OBS_MPH)
                and sv.finite(r["gust"], sv.MAX_OBS_MPH)
                and 0 < r["gust"] >= r["mph"]
                and sv.prediction(r)
                for r in rows
            )
            and rows == model.usable_hours(rows, frozen),
            "Unconfirmed station input",
        )
    return rows


def predictions(source, mass, run, inputs, frozen):
    cycle = utc(mass["cycle"])
    require(
        mass["status"] == "pass"
        and mass["replay"] is False
        and mass["solver"] == "mass_conservation"
        and mass["height_m"] == 10
        and mass["height_reference"] == "above vegetation"
        and all(source[k] == mass[k] for k in ("cycle", "landscape_sha256", "windninja_image"))
        and source["primary_generated_at"] == mass["generated_at"]
        and source["workflow_run"] == run
        and run
        and cycle == hour(cycle)
        and cycle <= utc(mass["generated_at"]) <= utc(source["generated_at"]) <= frozen
        and model.coefficients().keys() == STATIONS.keys() == inputs.keys(),
        "Wrong mass reference, timestamps or run",
    )
    recent = {sid: checked_inputs(inputs[sid], frozen) for sid in STATIONS}
    locations = {s: mass["stations"][s]["index"] for s in STATIONS}
    expected = {h["lead"]: h["valid_time"] for h in mass["hours"]}
    leads = [h["lead"] for h in source["hours"] + source["gaps"]]
    require(len(leads) == len(expected) and set(leads) == expected.keys(), "Lead mismatch")
    pairs = []
    for entry in source["hours"]:
        n, valid = entry["lead"], utc(entry["valid_time"])
        src, grid = entry["source"], entry["output"]
        require(
            type(n) is int
            and 1 <= n <= 18
            and valid == cycle + n * HOUR
            and entry["valid_time"] == expected[n] == src["valid_time"]
            and src["cycle"] == mass["cycle"]
            and src["lead"] == n
            and src["model"] == "hrrr80"
            and src["height_m_agl"] == 80
            and grid["mesh_m"] == 100
            and grid["input_height_m"] == 80
            and grid["output_height_m"] == 10
            and grid["indices"] == locations
            and entry["stations"].keys() == STATIONS.keys(),
            "Incompatible HRRR 80 m forecast",
        )
        if valid <= frozen or n > 6:
            continue
        for sid in STATIONS:
            raw = sv.prediction(entry["stations"][sid])
            pairs.append(
                dict(
                    station=sid,
                    cycle=mass["cycle"],
                    lead=n,
                    valid_time=iso(valid),
                    raw=raw,
                    **model.correct(sid, raw, recent[sid], valid, frozen),
                )
            )
    return pairs


def issue(source, mass, run, feeds, frozen):
    inputs = {sid: recent_inputs(feeds[sid], frozen) for sid in STATIONS}
    pairs = predictions(source, mass, run, inputs, frozen)
    require(pairs, "No prospective mass station hours in leads 1–6")
    return dict(
        version=model.VERSION, frozen_at=iso(frozen), inputs=inputs, source=source, pairs=pairs
    )


def accept(bundle, mass, run, publication, now):
    """Validate with the inputs frozen in the artifact. Never use a later feed here."""
    frozen = utc(bundle["frozen_at"])
    require(
        bundle["version"] == model.VERSION
        and frozen <= publication <= now
        and bundle["pairs"] == predictions(bundle["source"], mass, run, bundle["inputs"], frozen),
        "Inconsistent or late mass station issue",
    )
    return [
        dict(r, kind="forecast", published_at=iso(publication), run=run)
        for r in bundle["pairs"]
        if publication < utc(r["valid_time"])
    ]


def scores(rows):
    result = cs._score(rows, MODELS, "raw")
    return dict(result, issued=len(rows), pending=sum(r["status"] == "pending" for r in rows))


def report(prior, new, receipt, feeds, now):
    """First issue by cycle, latest eligible cycle per station-hour, identical paired samples."""
    runs = dict(prior.get("runs", {}))
    if new:
        runs.setdefault(new[0]["run"], receipt)
    unique = {}
    for r in prior.get("pairs", []) + new:
        valid, cycle, published = (utc(r[k]) for k in ("valid_time", "cycle", "published_at"))
        if valid <= hour(now) - sv.WINDOW:
            continue
        require(
            r["kind"] == "forecast"
            and r["station"] in STATIONS
            and r["run"] in runs
            and cycle == hour(cycle)
            and 1 <= r["lead"] <= 6
            and cycle + r["lead"] * HOUR == valid
            and cycle <= published < valid
            and published <= now
            and runs[r["run"]]["version"] == model.VERSION,
            "Invalid station calibration archive",
        )
        key = (r["station"], cycle, r["lead"])
        if key not in unique or published < utc(unique[key]["published_at"]):
            unique[key] = dict(r)
    rows = sorted(unique.values(), key=lambda p: (p["valid_time"], p["cycle"], p["station"]))
    latest = {(p["station"], p["valid_time"]): p for p in rows}
    snapshots = {s: cs._snapshot(feeds[s], now) for s in STATIONS}
    for p in rows:
        status, obs, reason, flags = cs._observations(
            p, snapshots[p["station"]], now, utc(p["valid_time"]), MODELS
        )
        for flag in BAD_WIND:
            if flag in flags:
                status, obs, reason = "excluded", None, flag
                break
        p.update(status=status, observed=obs, reason=reason, flags=flags)
    summary = {}
    selected = list(latest.values())
    for sid in ("all", *STATIONS):
        group = [r for r in rows if sid == "all" or r["station"] == sid]
        sample = [r for r in selected if sid == "all" or r["station"] == sid]
        summary[sid] = {
            "overall": scores(sample),
            "by_lead": {str(n): scores([p for p in group if p["lead"] == n]) for n in range(1, 7)},
            "strong": scores([p for p in sample if p["observed"] and p["observed"]["mph"] >= 30]),
            "with_recent": scores([p for p in sample if p["obs_count"]]),
        }
    card = dict(
        version=model.VERSION,
        latest_cycle=max((p["cycle"] for p in rows), default=None),
        stations=summary,
        pairs=selected[-90:],
    )
    archive = {"runs": {k: runs[k] for k in sorted({r["run"] for r in rows})}, "pairs": rows}
    return card, archive


def attach(result, prior, feeds, mass, data, publication):
    now = utc(result["generated_utc"])
    new, receipt = [], None
    if publication and (data / "files/mass80.json").is_file():
        try:
            bundle = json.loads((data / "files/mass80.json").read_bytes())
            run = json.loads((data / "files/provenance.json").read_bytes())["workflow_run"]
            new = accept(bundle, mass, run, publication, now)
            receipt = {k: v for k, v in bundle.items() if k != "pairs"}
        except (OSError, KeyError, ValueError, TypeError, OverflowError) as exc:
            print(f"::warning::Skipping incompatible mass80 station trial ({type(exc).__name__})")
    result["mass80"], result["mass80_archive"] = report(
        (prior or {}).get("mass80_archive", {}), new, receipt, feeds, now
    )
    print("HRRR 80 m station pairs published before valid time:", len(new))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--observations-dir", type=Path)
    args = parser.parse_args()
    source = json.loads(args.source.read_bytes())
    mass = json.loads((args.data / "summary.json").read_bytes())
    run = json.loads((args.data / "files/provenance.json").read_bytes())["workflow_run"]
    with ThreadPoolExecutor(max_workers=3) as pool:
        feeds = dict(
            zip(STATIONS, pool.map(lambda s: sv.retrieve(s, args.observations_dir), STATIONS))
        )
    bundle = issue(source, mass, run, feeds, datetime.now(UTC).replace(microsecond=0))
    sv.write_report(args.data / "files/mass80.json", bundle)
    print(
        "Frozen HRRR 80 m forecast pairs:",
        len(bundle["pairs"]),
        "input hours:",
        {k: len(v["hours"]) for k, v in bundle["inputs"].items()},
    )


if __name__ == "__main__":
    main()
