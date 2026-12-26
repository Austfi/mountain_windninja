"""Reproduce the station speed trial from a 31-day archive, without network access.

Run python fit_speed_trial.py ARCHIVE_DIRECTORY. The archive must include
base/training.csv and hrrr/hrrr_points.csv. Only aggregate results are printed.
The holdout is retrospective because forecast publication times are unknown.
"""

import argparse
import csv
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import fmean

STATIONS = ("CABP6", "CABP8", "CAHSB")
HOUR = timedelta(hours=1)
DAY = 24 * HOUR
PENALTY = 24 * 15**2  # 24 pseudo-observations of perfect 15 mph forecasts


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream)


def hour(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo != UTC or dt.minute or dt.second or dt.microsecond:
        raise ValueError(f"Expected exact UTC hour, got {value}")
    return dt


def speed(value):
    x = float(value)
    if not math.isfinite(x) or x < 0:
        raise ValueError("Expected a finite, nonnegative speed in mph")
    return x


def samples(root):
    """Require one observation bucket and one matched HRRR lead per site and hour."""
    forecasts = {}
    for row in rows(root / "hrrr" / "hrrr_points.csv"):
        if row["model"] != "hrrr10":
            continue
        lead = int(row["lead_hr"])
        if not 1 <= lead <= 6:
            continue
        key = row["station"], hour(row["valid_utc"])
        cycle = hour(row["cycle_utc"])
        if key in forecasts or cycle + lead * HOUR != key[1] or int(row["height_agl_m"]) != 10:
            raise ValueError(f"Duplicated or inconsistent HRRR input for {key}")
        # Match the 100 m comparison cell and precision of hrrr_at_same_cells.
        forecasts[key] = (
            cycle,
            lead,
            speed(row["speed_mph"]),
            round(speed(row["cell100_speed_mph"]), 2),
        )

    if not forecasts:
        raise ValueError("Missing 10 m HRRR forecasts at leads 1 through 6")
    start = min(t for _, t in forecasts)
    expected = {(sid, start + n * HOUR) for sid in STATIONS for n in range(31 * 24)}
    if forecasts.keys() != expected:
        raise ValueError("Expected all three stations for 31 consecutive days")

    training = {sid: [] for sid in STATIONS}
    testing = {sid: [] for sid in STATIONS}
    for row in rows(root / "base" / "training.csv"):
        sid, valid = row["station"], hour(row["valid_utc"])
        key = sid, valid
        if key not in forecasts:
            raise ValueError(f"Duplicate or unexpected observation bucket for {key}")
        cycle, lead, pin, cell = forecasts.pop(key)
        if (
            hour(row["f01_06_cycle_utc"]) != cycle
            or int(row["f01_06_lead_hr"]) != lead
            or speed(row["f01_06_hrrr10_mph"]) != pin
        ):
            raise ValueError(f"Training row and HRRR forecast disagree for {key}")
        split = (
            "train" if valid < start + 23 * DAY else "gap" if valid < start + 24 * DAY else "test"
        )
        if row["split"] != split:
            raise ValueError(f"Expected chronological {split} split for {key}")
        status = row["status"]
        if status not in ("usable", "review", "missing") or row["usable_vector"] != (
            "1" if status == "usable" else "0"
        ):
            raise ValueError(f"Inconsistent quality flags for {key}")
        if status == "usable" and split != "gap":
            bucket = training if split == "train" else testing
            bucket[sid].append((cell, speed(row["obs_mph"])))
    if forecasts:
        raise ValueError("Missing observation buckets. Retain explicit missing-value rows.")
    return start, training, testing


def fit(points):
    if len(points) < 48:
        raise ValueError("Fewer than 48 eligible training hours")
    gain = (math.fsum(x * y for x, y in points) + PENALTY) / (
        math.fsum(x * x for x, _ in points) + PENALTY
    )
    return round(gain, 6)


def report(site, pairs):
    # Filter the observed sample once, using identical hours for both forecasts.
    for label, group in (
        ("all", pairs),
        (">=30", [p for p in pairs if p[0] >= 30]),
        ("<15", [p for p in pairs if p[0] < 15]),
    ):
        for i, model in enumerate(("HRRR", "MOS"), start=1):
            prefix = f"{site:6} {label:4} {model:4} {len(group):4}"
            if not group:
                print(prefix, "    —       —      —     —     —")
                continue
            errors = [p[i] - p[0] for p in group]
            hits = sum(p[0] >= 30 and p[i] >= 30 for p in group)
            misses = sum(p[0] >= 30 and p[i] < 30 for p in group)
            false_alarms = sum(p[0] < 30 and p[i] >= 30 for p in group)
            print(
                f"{prefix} {fmean(map(abs, errors)):7.3f} {fmean(errors):8.3f}"
                f" {hits:5} {misses:5} {false_alarms:5}"
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    start, training, testing = samples(args.archive)
    gains = {sid: fit(training[sid]) for sid in STATIONS}
    print("Retrospective UTC intervals, exclusive ends")
    print("Training", start, "to", start + 23 * DAY)
    print("Holdout ", start + 24 * DAY, "to", start + 31 * DAY)
    pooled = []
    by_site = {}
    for sid in STATIONS:
        if not testing[sid]:
            raise ValueError(f"{sid} has no usable holdout hours")
        print(f"{sid}  train {len(training[sid]):4}  gain {gains[sid]:.6f}")
        by_site[sid] = [(y, x, round(x * gains[sid], 2)) for x, y in testing[sid]]
        pooled.extend(by_site[sid])
    print("Observed speeds and errors in mph. Events use 30 mph. FA means false alarms.")
    print("Site   Obs  Run     N     MAE     Bias  Hits  Miss    FA")
    report("Pooled", pooled)
    for sid in STATIONS:
        report(sid, by_site[sid])


if __name__ == "__main__":
    main()
