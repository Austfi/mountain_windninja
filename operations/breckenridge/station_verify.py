"""Compare both Breckenridge WindNinja fields to HRRR and measured winds.

The forecast files must be the two models' independently checked station
summaries. The station feed is public and does not require a Synoptic token.
Run with Python 3.11+ and --help. All times used for matching are UTC.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import gzip
from http.client import HTTPException
import json
import math
from pathlib import Path
import re
from statistics import fmean
import sys
import time
from urllib.request import Request, urlopen

import speed_trial

STATIONS = {
    "CABP6": ("Peak 6", 39.4936, -106.1114),
    "CABP8": ("Peak 8", 39.4727, -106.1025),
    "CAHSB": ("Horseshoe Bowl", 39.4753, -106.0915),
}
SOURCES = {
    sid: f"https://storage.googleapis.com/breckwx-prod-observations/public/{sid}.json"
    for sid in STATIONS
}
MODELS = ("hrrr", "mass", "momentum")
KINDS = ("forecast", "hindcast", "nowcast")
HOUR = timedelta(hours=1)
WINDOW = timedelta(days=31)
DIRECTION_MIN = 5
# Synoptic's physical range check, https://docs.synopticdata.com/services/mesonet-data-qc
MAX_OBS_MPH = 102.89 / 0.44704


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def utc(value):
    dt = datetime.fromisoformat(value)
    require(dt.tzinfo is not None, "Timestamp must include a time zone")
    return dt.astimezone(UTC)


def iso(dt):
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def hour(dt):
    return dt.replace(minute=0, second=0, microsecond=0)


def finite(x, maximum):
    return type(x) in (int, float) and math.isfinite(x) and 0 <= x <= maximum


def download(sid, directory=None):
    if directory:
        return json.loads((directory / (sid + ".json")).read_bytes())
    for attempt in range(3):
        try:
            req = Request(SOURCES[sid], headers={"Accept-Encoding": "gzip"})
            with urlopen(req, timeout=12) as response:
                buf = response.read(8_000_001)
            require(len(buf) <= 8_000_000, "Unexpectedly large station feed")
            if buf.startswith(b"\x1f\x8b"):
                buf = gzip.decompress(buf)
            return json.loads(buf)
        except (ValueError, OSError, EOFError, HTTPException):
            if attempt == 2:
                raise
            time.sleep(2**attempt)


def station_series(sid, data, now):
    name, lat, lon = STATIONS[sid]
    require(
        data["station"] == sid and data["schema_version"] == 1,
        "Wrong station or schema",
    )
    require(
        abs(data["latitude"] - lat) < 0.0007 and abs(data["longitude"] - lon) < 0.0009,
        "Station location changed. Check model sample coordinates.",
    )
    units = data["units"]
    require(
        units["wind_speed"] == units["wind_gust"] == "mph"
        and units["wind_direction"] == "degrees",
        "Unexpected station units",
    )
    fetched, observed = utc(data["fetched_utc"]), utc(data["observed_utc"])
    require(observed <= fetched <= now + timedelta(minutes=5), "Bad station timestamps")
    rows = {}
    bad = {}
    for row in data.get("history", []) + data["hours"]:
        dt = utc(row["time"])
        require(dt == hour(dt) and dt not in rows, "Duplicated or shifted station hour")
        rows[dt] = row
    require(rows, "Empty observation feed")
    # BreckWx exclusions are UNIX timestamps. Also detect a new 24-hour
    # flatline before its separately cached validation block is refreshed.
    excluded = (data.get("validation") or {}).get("excluded_wind_hours", [])
    run = []
    for dt, row in sorted(rows.items()):
        speed, gust = row.get("wind_speed"), row.get("wind_gust")
        if (
            speed == gust == 0
            and finite(speed, MAX_OBS_MPH)
            and finite(gust, MAX_OBS_MPH)
        ):
            if run and dt - run[-1] != HOUR:
                run = []
            run.append(dt)
            if len(run) == 24:
                bad.update(dict.fromkeys(run, "zero_speed_and_gust_24h"))
            elif len(run) > 24:
                bad[dt] = "zero_speed_and_gust_24h"
        else:
            run = []
        if speed is not None and not finite(speed, MAX_OBS_MPH):
            bad[dt] = "speed_range"
        if int(dt.timestamp()) in excluded:
            bad[dt] = "breckwx_qc"
    available = [
        dt
        for dt, r in rows.items()
        if dt <= observed and dt not in bad and finite(r.get("wind_speed"), MAX_OBS_MPH)
    ]
    latest = max(available, default=None)
    meta = {
        "name": name,
        "source_url": SOURCES[sid],
        "status": "current" if latest and now - latest < 3 * HOUR else "stale",
        "observed_utc": iso(observed),
        "last_wind_utc": iso(latest) if latest else None,
        "fetched_utc": iso(fetched),
        "elevation_ft": data.get("elevation_ft"),
        "latitude": data["latitude"],
        "longitude": data["longitude"],
        "anemometer_height_m": None,
    }
    return meta, rows, bad


def retrieve(sid, directory):
    try:
        return station_series(sid, download(sid, directory), datetime.now(UTC))
    except (
        ValueError,
        TypeError,
        OSError,
        KeyError,
        EOFError,
        OverflowError,
        HTTPException,
        AttributeError,
    ) as exc:
        print(f"{sid} unavailable ({type(exc).__name__})", file=sys.stderr)
        name, lat, lon = STATIONS[sid]
        return (
            {
                "name": name,
                "source_url": SOURCES[sid],
                "status": "unavailable",
                "observed_utc": None,
                "fetched_utc": None,
                "last_wind_utc": None,
                "latitude": lat,
                "longitude": lon,
                "elevation_ft": None,
                "anemometer_height_m": None,
            },
            {},
            {},
        )


def prediction(sample):
    speed, direction = sample["mph"], sample["from_deg_true"]
    require(finite(speed, 280), "Invalid wind speed in forecast")
    require(
        direction is None or finite(direction, 360),
        "Invalid wind direction in forecast",
    )
    return {
        "mph": speed,
        "from_deg_true": direction % 360 if direction is not None else None,
    }


def pair_models(mass, momentum, publication, now):
    """A null publication is reserved for explicitly requested retrospective runs."""
    start = utc(mass["cycle"])
    require(start == hour(start) and start <= now, "Invalid cycle")
    for summary, solver, surface in (
        (mass, "mass_conservation", "native-spatial"),
        (momentum, "momentum", "breck-wall-v1"),
    ):
        require(
            summary["solver"] == solver and summary["ground_model"] == surface,
            "Unexpected solver or ground model",
        )
        require(
            summary["replay"] is (publication is None),
            "Replay flag and verification mode disagree",
        )
        require(
            summary["windninja_version"] == "4.0.0"
            and summary["vegetation"] == "landfire_2025"
            and summary["height_m"] == 10
            and summary["height_reference"] == "above vegetation",
            "Incompatible model version, vegetation or wind height",
        )
        require(
            re.fullmatch(
                r"ghcr\.io/austfi/mountain-windninja@sha256:[a-f0-9]{64}",
                summary["windninja_image"],
            )
            and re.fullmatch(r"[a-f0-9]{64}", summary["landscape_sha256"])
            and summary["landscape_sha256"] == mass["landscape_sha256"],
            "Bad image reference or inconsistent landscape",
        )
        require(summary.get("status") == "pass", "Unverified forecast")
        require(utc(summary["cycle"]) == start, "Mismatched cycles")
        created = utc(summary["generated_at"])
        require(start <= created <= now, "Invalid forecast generation time")
        if publication is not None:
            require(created <= publication <= now, "Invalid publication time")
        require(len(summary["hours"]) == 6, "Expected six forecast hours")
    pairs = []
    last = None
    for a, b in zip(mass["hours"], momentum["hours"], strict=True):
        valid, lead = utc(a["valid_time"]), a["lead"]
        require(
            type(lead) is int
            and lead >= 1
            and lead == b["lead"]
            and valid == start + lead * HOUR == utc(b["valid_time"])
            and (last is None or valid == last + HOUR),
            "Mismatched or discontinuous forecast hours",
        )
        last = valid
        kind = (
            "hindcast"
            if publication is None
            else ("forecast" if publication < valid else "nowcast")
        )
        for sid in STATIONS:
            hrrr = prediction(a["hrrr_at_same_cells"][sid])
            require(
                hrrr == prediction(b["hrrr_at_same_cells"][sid]),
                "HRRR baseline changed",
            )
            pairs.append(
                {
                    "station": sid,
                    "cycle": iso(start),
                    "lead": lead,
                    "valid_time": iso(valid),
                    "kind": kind,
                    "published_at": iso(publication) if publication else None,
                    "hrrr": hrrr,
                    "mass": prediction(a["station_locations"][sid]),
                    "momentum": prediction(b["station_locations"][sid]),
                }
            )
    return pairs


def reconcile(pair, feed, now):
    """Only finalized hourly buckets are eligible. Never fill a gap from 'latest'."""
    meta, rows, bad = feed
    dt = utc(pair["valid_time"])
    if pair["kind"] == "nowcast" and utc(pair["published_at"]) >= dt + HOUR:
        return "excluded", None, "published_after_bucket"
    if dt + HOUR > now:
        return "pending", None, "unfinished_hour"
    if meta["status"] == "unavailable" or utc(meta["fetched_utc"]) < dt + HOUR:
        # Keep only this exact hour's already verified observation through an outage.
        if pair.get("status") == "matched" and pair.get("observed"):
            return "matched", pair["observed"], "previously_matched"
        return "unavailable", None, "station_not_refreshed"
    if dt in bad:
        return "excluded", None, bad[dt]
    row = rows.get(dt)
    if not row or row.get("wind_speed") is None or dt > utc(meta["observed_utc"]):
        return "missing", None, "missing_speed"
    speed, direction = row["wind_speed"], row.get("wind_direction")
    if not finite(speed, MAX_OBS_MPH):
        return "excluded", None, "speed_range"
    angle = direction % 360 if finite(direction, 360) and speed > 0 else None
    reason = "no_usable_direction" if speed > 0 and angle is None else None
    return "matched", {"mph": speed, "from_deg_true": angle}, reason


def vector(x):
    if x["mph"] == 0:
        return 0.0, 0.0
    if x["from_deg_true"] is None:
        return None
    angle = math.radians(x["from_deg_true"])
    return -x["mph"] * math.sin(angle), -x["mph"] * math.cos(angle)


def score(rows):
    valid = [r for r in rows if r["status"] == "matched"]
    direction = [
        r
        for r in valid
        if r["observed"]["mph"] >= DIRECTION_MIN
        and all(
            r[key]["from_deg_true"] is not None and r[key]["mph"] > 0
            for key in (*MODELS, "observed")
        )
    ]
    vectors = [
        r
        for r in valid
        if all(vector(r[key]) is not None for key in (*MODELS, "observed"))
    ]
    metrics = {}
    for model in MODELS:
        errors = [r[model]["mph"] - r["observed"]["mph"] for r in valid]
        angles = [
            abs(
                (r[model]["from_deg_true"] - r["observed"]["from_deg_true"] + 180) % 360
                - 180
            )
            for r in direction
        ]
        squared = [
            math.dist(vector(r[model]), vector(r["observed"])) ** 2 for r in vectors
        ]
        metrics[model] = {
            "mae_mph": round(fmean(map(abs, errors)), 3) if errors else None,
            "bias_mph": round(fmean(errors), 3) if errors else None,
            "direction_mae_deg": round(fmean(angles), 2) if angles else None,
            "vector_rmse_mph": round(math.sqrt(fmean(squared)), 3) if squared else None,
        }
    return {
        "n": len(valid),
        "n_direction": len(direction),
        "n_vector": len(vectors),
        "models": metrics,
        "exclusions": dict(
            Counter(r["status"] for r in rows if r["status"] != "matched")
        ),
        "exclusion_reasons": dict(
            Counter(
                r["reason"]
                for r in rows
                if r["status"] != "matched" and r.get("reason")
            )
        ),
    }


def by_station(rows):
    return {
        "all": score(rows),
        **{sid: score([r for r in rows if r["station"] == sid]) for sid in STATIONS},
    }


def run_metadata(mass, momentum):
    fields = (
        "generated_at",
        "solver",
        "replay",
        "windninja_version",
        "vegetation",
        "ground_model",
        "height_m",
        "height_reference",
        "windninja_image",
        "landscape_sha256",
    )
    return {
        name: {k: summary[k] for k in fields}
        for name, summary in (("mass", mass), ("momentum", momentum))
    }


def run_key(pair):
    return pair["cycle"] + "/" + (pair["published_at"] or "hindcast")


def compile_report(new, prior, feeds, now, metadata=None):
    if prior is not None:
        require(
            prior["schema_version"] == 1 and not prior.get("compact"),
            "Bad prior archive",
        )
    provenance = (prior or {}).get("runs", {}).copy()
    if new and metadata:
        provenance.setdefault(run_key(new[0]), metadata)
    unique = {}
    for pair in (prior or {}).get("pairs", []) + new:
        dt = utc(pair["valid_time"])
        if dt <= hour(now) - WINDOW:
            continue
        require(pair["station"] in STATIONS and pair["kind"] in KINDS, "Invalid pair")
        retrospective = pair["kind"] == "hindcast"
        if not retrospective:
            require(
                (utc(pair["published_at"]) < dt) == (pair["kind"] == "forecast"),
                "Attempted to score a late publication as a forecast",
            )
        key = (retrospective, pair["station"], pair["cycle"], pair["lead"])
        # Keep the earliest release, even if a later refresh reissued the same HRRR cycle.
        if key not in unique or (
            not retrospective
            and utc(pair["published_at"]) < utc(unique[key]["published_at"])
        ):
            unique[key] = dict(pair)
    pairs = sorted(
        unique.values(), key=lambda r: (r["valid_time"], r["cycle"], r["station"])
    )
    for row in pairs:
        status, sample, reason = reconcile(row, feeds[row["station"]], now)
        row.update(status=status, observed=sample, reason=reason)
    retained = {run_key(row) for row in pairs}
    scores, leads = {}, {}
    for kind in KINDS:
        group = [row for row in pairs if row["kind"] == kind]
        # Ordered by valid hour and cycle, last row per site/hour is the newest eligible cycle.
        latest = {(row["station"], row["valid_time"]): row for row in group}
        scores[kind] = by_station(list(latest.values()))
        leads[kind] = {
            str(n): by_station([row for row in group if row["lead"] == n])
            for n in sorted({row["lead"] for row in group})
        }
    return {
        "schema_version": 1,
        "generated_utc": iso(now),
        "window_days": 31,
        "stations": {sid: feed[0] for sid, feed in feeds.items()},
        "scores": scores,
        "speed_trial": speed_trial.report(pairs),
        "by_lead": leads,
        "runs": {key: val for key, val in provenance.items() if key in retained},
        "pairs": pairs,
        "method": {
            "observations": "BreckWx, Vail Resorts via Synoptic Data",
            "window": "UTC hour starting at valid time, finalized after that hour",
            "wind": "Reported speed mean in mph and speed-weighted direction. No gusts.",
            "forecast": "Both solvers published strictly before valid time.",
            "nowcast": "Published at or after valid time, outside prospective scores.",
            "hindcast": "Retrospective model runs, kept separate from prospective scores.",
            "sampling": "Latest eligible HRRR cycle per station and valid hour in each group.",
            "direction": "Wrapped angle error when observed speed is at least 5 mph and all bearings exist.",
            "vector": "Root mean squared Euclidean error of reconstructed horizontal vectors in mph.",
            "bias": "Forecast minus observation in mph.",
            "limits": "Sensor height, averaging interval within the hour, and icing are unverified. No height adjustment.",
        },
    }


def write_report(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(report, allow_nan=False, separators=(",", ":")) + "\n")
    tmp.replace(path)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mass", type=Path)
    p.add_argument("--momentum", type=Path)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--published-at", type=utc, help="Actual post-publication UTC timestamp"
    )
    mode.add_argument("--hindcast", action="store_true", help="Retrospective runs only")
    mode.add_argument(
        "--refresh-only", action="store_true", help="Rescore stored pairs"
    )
    p.add_argument("--prior", type=Path, help="Previous complete verification JSON")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--compact", type=Path, help="Optional small UI scorecard")
    p.add_argument(
        "--observations-dir", type=Path, help="Local <station ID>.json snapshots"
    )
    args = p.parse_args()
    prior = json.loads(args.prior.read_bytes()) if args.prior else None
    metadata = None
    if args.refresh_only:
        if not prior or args.mass or args.momentum:
            p.error("--refresh-only requires --prior and no model inputs")
        pairs = []
    else:
        if not args.mass or not args.momentum:
            p.error("--mass and --momentum are required together")
        mass = json.loads(args.mass.read_bytes())
        momentum = json.loads(args.momentum.read_bytes())
        pairs = pair_models(mass, momentum, args.published_at, datetime.now(UTC))
        metadata = run_metadata(mass, momentum)
        candidate = args.mass.parent / "files/speed_trial.json"
        if args.published_at and candidate.is_file():
            try:
                speed_trial.attach(pairs, mass, json.loads(candidate.read_bytes()))
            except (OSError, ValueError, KeyError, TypeError) as exc:
                print(f"::warning::Skipping incompatible speed trial ({type(exc).__name__})")
    if args.compact and args.compact.resolve() == args.out.resolve():
        p.error("The full archive and compact scorecard must have different paths")
    with ThreadPoolExecutor(max_workers=3) as pool:
        feeds = dict(
            zip(
                STATIONS,
                pool.map(lambda s: retrieve(s, args.observations_dir), STATIONS),
            )
        )
    report = compile_report(
        pairs, prior, feeds, datetime.now(UTC).replace(microsecond=0), metadata
    )
    import mass80_trial

    mass80_trial.attach(
        report, prior, feeds, mass if args.published_at else None,
        args.mass.parent if args.published_at else None, args.published_at,
    )
    write_report(args.out, report)
    if args.compact:
        report.pop("mass80_archive")
        recent = []
        for kind in KINDS:
            latest = {
                (r["station"], r["valid_time"]): r
                for r in report["pairs"] if r["kind"] == kind
            }
            recent.extend(list(latest.values())[-72:])
        refs = {run_key(r) for r in recent}
        runs = {k: v for k, v in report["runs"].items() if k in refs}
        write_report(
            args.compact, {**report, "compact": True, "pairs": recent, "runs": runs}
        )
    print(
        json.dumps(
            {
                "station_status": {
                    s: info["status"] for s, info in report["stations"].items()
                },
                "matched_station_hours": {
                    k: report["scores"][k]["all"]["n"] for k in KINDS
                },
            }
        )
    )


if __name__ == "__main__":
    main()
