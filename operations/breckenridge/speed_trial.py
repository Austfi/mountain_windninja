"""Issue and score a frozen speed-only station experiment without altering a grid."""

import json
import math
import sys
from datetime import datetime
from pathlib import Path
from statistics import fmean

VERSION = "hrrr10-cell-speed-v1"
GAINS = {"CABP6": 2.034322, "CABP8": 1.834398, "CAHSB": 1.263627}
CELLS = {"CABP6": 2841, "CABP8": 5148, "CAHSB": 4958}
MODELS = ("hrrr", "adjusted", "mass", "momentum")


def issue(summary):
    """Run before the public push. The only weather inputs are the checked HRRR winds."""
    if (
        summary["status"] != "pass"
        or summary["replay"] is not False
        or summary["solver"] != "mass_conservation"
        or any(summary["stations"][s]["index"] != i for s, i in CELLS.items())
    ):
        raise ValueError("Incompatible station sampling or source")
    points = []
    for h in summary["hours"]:
        if not 1 <= h["lead"] <= 6:
            continue
        for site, gain in GAINS.items():
            raw = h["hrrr_at_same_cells"][site]["mph"]
            if type(raw) not in (int, float) or not 0 <= raw <= 280:
                raise ValueError("Invalid HRRR speed")
            points.append(
                {
                    "station": site,
                    "valid_time": h["valid_time"],
                    "lead": h["lead"],
                    "raw_mph": raw,
                    "adjusted_mph": round(raw * gain, 2),
                }
            )
    return {
        "version": VERSION,
        "cycle": summary["cycle"],
        "generated_at": summary["generated_at"],
        "gains": GAINS,
        "points": points,
    }


def attach(pairs, summary, published):
    # Regenerating this file *after* publication would let old predictions enter
    # the live test. Require the issue from the same published forecast artifact.
    if published != issue(summary):
        raise ValueError("Speed experiment differs from the verified forecast")
    points = {(p["station"], p["valid_time"]): p for p in published["points"]}
    for pair in pairs:
        p = points.get((pair["station"], pair["valid_time"]))
        if not p or pair["kind"] != "forecast":
            continue
        if not (
            pair["cycle"] == published["cycle"]
            and p["lead"] == pair["lead"]
            and pair["hrrr"]["mph"] == p["raw_mph"]
            and datetime.fromisoformat(published["generated_at"])
            <= datetime.fromisoformat(pair["published_at"])
            < datetime.fromisoformat(p["valid_time"])
        ):
            raise ValueError("Invalid speed experiment timing or raw input")
    for pair in pairs:
        p = points.get((pair["station"], pair["valid_time"]))
        if p and pair["kind"] == "forecast":
            pair["speed_trial"] = {"version": VERSION, "mph": p["adjusted_mph"]}


def scores(rows):
    result = {}
    for key in MODELS:
        errors, hit, missed, false = [], 0, 0, 0
        for r in rows:
            predicted = r["speed_trial" if key == "adjusted" else key]["mph"]
            observed = r["observed"]["mph"]
            errors.append(predicted - observed)
            hit += predicted >= 30 and observed >= 30
            missed += predicted < 30 <= observed
            false += observed < 30 <= predicted
        result[key] = {
            "mae_mph": round(fmean(map(abs, errors)), 3) if errors else None,
            "bias_mph": round(fmean(errors), 3) if errors else None,
            "hits": hit,
            "misses": missed,
            "false_alarms": false,
        }
    return {"n": len(rows), "models": result}


def report(pairs):
    """Select the newest eligible cycle per site/hour before looking at observations."""
    latest = {}
    for r in pairs:
        candidate = r.get("speed_trial") or {}
        if (
            candidate.get("version") != VERSION
            or r["kind"] != "forecast"
            or not 1 <= r["lead"] <= 6
            or datetime.fromisoformat(r["published_at"]) >= datetime.fromisoformat(r["valid_time"])
            or not math.isfinite(candidate["mph"])
            or candidate["mph"] != round(GAINS[r["station"]] * r["hrrr"]["mph"], 2)
        ):
            continue
        key = (r["station"], r["valid_time"])
        if key not in latest or r["cycle"] > latest[key]["cycle"]:
            latest[key] = r
    results = {}
    for site in ("all", *GAINS):
        selected = [r for r in latest.values() if site == "all" or r["station"] == site]
        matched = [r for r in selected if r["status"] == "matched"]
        results[site] = {
            "issued": len(selected),
            "pending": sum(r["status"] == "pending" for r in selected),
            "all": scores(matched),
            "light": scores([r for r in matched if r["observed"]["mph"] < 15]),
            "strong": scores([r for r in matched if r["observed"]["mph"] >= 30]),
        }
    return {"version": VERSION, "gains": GAINS, "stations": results}


if __name__ == "__main__":
    root = Path(sys.argv[1])
    data = issue(json.loads((root / "summary.json").read_bytes()))
    (root / "files/speed_trial.json").write_text(json.dumps(data, allow_nan=False) + "\n")
