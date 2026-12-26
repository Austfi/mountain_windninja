"""Replay the frozen station corrections against the December 2026 holdout.

Run python backtest_mass80.py ARCHIVE_DIRECTORY with base/training.csv and
replay/replay.csv. The archive's mass100 columns refer to 100 m grid cells
with HRRR 80 m forcing. Actual issue and observation receipt times are unknown.
We simulate issue at cycle + 90 minutes and observation arrival 15 minutes
after the UTC hour closes. These scores are separate from live verification.
"""

import argparse
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import compare_score
import mass80_model
from fit_speed_trial import DAY, HOUR, STATIONS, hour, rows, speed

START = datetime(2026, 11, 25, 4, tzinfo=UTC)
TRAIN_END, TEST_START, END = (START + n * DAY for n in (23, 24, 31))
ISSUE_DELAY = timedelta(minutes=90)
OBS_LAG = timedelta(minutes=15)
MODELS = ("raw", "sector", "full")


def bearing(value):
    degrees = float(value)
    if not 0 <= degrees <= 360:
        raise ValueError("Expected wind direction in degrees from true north")
    return degrees % 360


def observation(row):
    status = row["status"]
    if status not in ("usable", "missing", "review") or row["usable_vector"] != (
        "1" if status == "usable" else "0"
    ):
        raise ValueError("Inconsistent observation quality flags")
    if status != "usable":
        return None
    mph, gust = speed(row["obs_mph"]), speed(row["obs_gust_mph"])
    if gust == 0 or gust < mph:
        return None
    direction = None if mph == 0 or row["direction_review"] else bearing(row["obs_from_deg"])
    return {"mph": mph, "from_deg_true": direction}


def load_archive(root):
    """Audit all station-hours, including missing observations, before scoring."""
    expected = {(site, START + n * HOUR) for site in STATIONS for n in range(31 * 24)}
    forecasts = {}
    for row in rows(root / "replay" / "replay.csv"):
        key = row["station"], hour(row["valid_utc"])
        cycle, lead = hour(row["cycle_utc"]), int(row["lead_hr"])
        if (
            key not in expected
            or cycle.hour % 6 != 1
            or not 1 <= lead <= 6
            or cycle + lead * HOUR != key[1]
        ):
            raise ValueError(f"Duplicate, unexpected or misaligned replay row for {key}")
        expected.remove(key)
        forecasts[key] = cycle, lead, speed(row["speed_mph"]), bearing(row["direction_deg"])
    if expected:
        raise ValueError("Incomplete 31-day replay")

    buckets = {}
    for row in rows(root / "base" / "training.csv"):
        site, valid = key = row["station"], hour(row["valid_utc"])
        if key not in forecasts:
            raise ValueError(f"Duplicate or unexpected training row for {key}")
        cycle, lead, mph, direction = forecasts.pop(key)
        split = "train" if valid < TRAIN_END else "gap" if valid < TEST_START else "test"
        if (
            row["split"] != split
            or hour(row["f01_06_cycle_utc"]) != cycle
            or int(row["f01_06_lead_hr"]) != lead
            or speed(row["mass100_mph"]) != mph
            or bearing(row["mass100_from_deg"]) != direction
        ):
            raise ValueError(f"Split or replay mismatch for {key}")
        raw = {"mph": mph, "from_deg_true": direction if mph >= 1 else None}
        buckets[site, valid] = cycle, raw, observation(row)
    if forecasts:
        raise ValueError("Missing training rows. Preserve explicit gaps.")
    return buckets


def recent_hours(buckets, site, issued):
    """Only finalized prior station hours, including those in the gap or earlier test."""
    latest = (issued - HOUR - OBS_LAG).replace(minute=0, second=0, microsecond=0)
    recent = []
    when = latest
    while when >= issued - 4 * HOUR and len(recent) < 3:
        bucket = buckets.get((site, when))
        if bucket and bucket[2] is not None:
            recent.append({"time": when, **bucket[2]})
        when -= HOUR
    return recent if recent and issued - recent[0]["time"] < 3 * HOUR else []


def simulate(buckets):
    matched = {site: [] for site in STATIONS}
    counts = Counter()
    for (site, valid), (cycle, raw, observed) in sorted(
        buckets.items(), key=lambda item: item[0][1]
    ):
        if observed is None:
            continue
        if valid < TEST_START:
            counts["train" if valid < TRAIN_END else "gap"] += 1
            continue
        if valid >= END:
            continue
        counts["test"] += 1
        issued = cycle + ISSUE_DELAY
        if issued >= valid:
            counts["late"] += 1
            continue
        recent = recent_hours(buckets, site, issued)
        static = mass80_model.correct(site, raw, [], valid, issued)
        full = mass80_model.correct(site, raw, recent, valid, issued)
        matched[site].append(
            {
                "status": "matched",
                "flags": [],
                "observed": observed,
                "raw": raw,
                "sector": static["corrected"],
                "full": full["corrected"],
                "used_recent": full["obs_weight"] > 0,
            }
        )
    return matched, counts


def metrics(matches):
    def scores(group):
        return compare_score._score(group, MODELS, "raw")

    overall = scores(matches)
    high = scores([m for m in matches if m["observed"]["mph"] >= 30])
    light = scores([m for m in matches if m["observed"]["mph"] < 15])
    return overall, high, light


def report(site, matches):
    overall, high, light = metrics(matches)
    used = sum(m["used_recent"] for m in matches)
    print(
        f"{site}  speed {overall['n']}  vector {overall['n_vector']}  "
        f"direction {overall['n_direction']}  >=30 {high['n']}  <15 {light['n']}  "
        f"recent obs used {used}"
    )
    for model, score in overall["models"].items():
        values = (
            score["mae_mph"],
            score["bias_mph"],
            score["vector_rmse_mph"],
            score["direction_mae_deg"],
            high["models"][model]["mae_mph"],
            light["models"][model]["mae_mph"],
        )
        print(f"  {model:7}", *(f"{x:9.3f}" if x is not None else "        —" for x in values))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    buckets = load_archive(parser.parse_args().archive)
    matched, counts = simulate(buckets)
    print("Retrospective simulation, UTC start inclusive and end exclusive")
    print("Train", START, "to", TRAIN_END, " Holdout", TEST_START, "to", END)
    print("Assumptions: issue cycle + 90 min, observation hour end + 15 min. Leads 2–6.")
    print(
        f"Paired rows {len(buckets)}. Usable train {counts['train']}, gap {counts['gap']}, "
        f"test {counts['test']}. Excluded lead 1 from test {counts['late']}."
    )
    print("Errors in mph except wrapped direction MAE in degrees (observed >=5 mph).")
    print("  Model          MAE      Bias    V-RMSE   Dir-MAE   >=30 MAE   <15 MAE")
    report("Pooled", [m for group in matched.values() for m in group])
    for site, matches in matched.items():
        report(site, matches)


if __name__ == "__main__":
    main()
