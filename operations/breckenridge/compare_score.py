"""Prospective comparison on the issue ledger's 30-day window.

The caller supplies a single UTC cutoff, a station_verify feed per site and
records for the complete comparison. No downloads or file writes happen here.
A score samples each station and valid hour once. Lead scores additionally
condition on the issued forecast's lead, so their counts need not sum to n.
"""

import math
from collections import Counter
from statistics import fmean

import station_verify as sv

MODELS = ("hrrr", "mass", "momentum", "hrrr80", "rrfs80", "nbm")
CONTROL = "mass"
EVENT_MPH = 30
SECTORS = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")
SPEED_BINS = ("<15", "15–29", "30+")
ZERO = "speed_and_gust_zero"


def _observations(pair, feed, now, valid):
    """Reconcile one eligible pair against the exact hour and retain QC flags."""
    status, sample, reason = sv.reconcile(pair, feed, now)
    flags = []
    if status == "matched":
        speed = sample["mph"]
        if not sv.finite(speed, sv.MAX_OBS_MPH):
            return "excluded", None, "speed_range", []
        if reason == "previously_matched":
            # Keep the original gust check when the feed is temporarily absent.
            flags = list(pair.get("flags", []))
            if reason not in flags:
                flags.append(reason)
        else:
            gust = feed[1][valid].get("wind_gust")
            if not sv.finite(gust, sv.MAX_OBS_MPH):
                flags.append("missing_or_invalid_gust")
            elif speed == gust == 0:
                flags.append(ZERO)
            elif gust < speed:
                flags.append("gust_below_speed")
            if reason:
                flags.append(reason)
            if any(
                pair[m]["mph"] > 0 and pair[m]["from_deg_true"] is None for m in MODELS
            ):
                flags.append("missing_model_direction")
    return status, sample, reason, flags


def _reconcile(pair, feeds, now):
    station = pair["station"]
    lead = pair["lead"]
    valid, cycle = sv.utc(pair["valid_time"]), sv.utc(pair["cycle"])
    sv.require(
        station in sv.STATIONS
        and type(lead) is int
        and 1 <= lead <= 18
        and valid == sv.hour(valid) == cycle + lead * sv.HOUR,
        "Invalid comparison station, cycle, valid hour or lead",
    )
    issued = sv.utc(pair["published_at"]) if pair.get("published_at") else None
    # The joint publication time controls eligibility even if the supplied
    # label says 'forecast'. Late retries cannot become prospective forecasts.
    if not issued or issued < cycle or issued > now:
        reason = "unverified_publication"
    elif issued >= valid or pair.get("kind") != "forecast":
        reason = "not_prepublished"
    else:
        reason = None
        try:
            for model in MODELS:
                sv.prediction(pair[model])
        except (KeyError, TypeError, ValueError):
            reason = "incomplete_forecast"

    if reason:
        result = ("excluded", None, reason, [])
    else:
        result = _observations(pair, feeds[station], now, valid)
    status, observed, why, flags = result
    pair.update(status=status, observed=observed, reason=why, flags=flags)
    # Pair selection depends only on forecast availability, never the observed
    # wind or its QC status. Prefer the latest eligible cycle, then first issue.
    priority = (reason is not None, lead, issued or valid)
    return (station, valid), priority


def _score(rows):
    matches = [p for p in rows if p["status"] == "matched"]
    direction = [
        p
        for p in matches
        if p["observed"]["mph"] >= sv.DIRECTION_MIN
        and all(
            p[m]["mph"] > 0 and p[m]["from_deg_true"] is not None
            for m in (*MODELS, "observed")
        )
    ]
    vectors = [{m: sv.vector(p[m]) for m in (*MODELS, "observed")} for p in matches]
    vectors = [v for v in vectors if None not in v.values()]
    scores = {}
    control = (
        fmean(abs(p[CONTROL]["mph"] - p["observed"]["mph"]) for p in matches)
        if matches
        else None
    )
    observed_events = sum(p["observed"]["mph"] >= EVENT_MPH for p in matches)
    for model in MODELS:
        errors = [p[model]["mph"] - p["observed"]["mph"] for p in matches]
        mae = fmean(map(abs, errors)) if matches else None
        angles = [
            abs(
                (p[model]["from_deg_true"] - p["observed"]["from_deg_true"] + 180) % 360
                - 180
            )
            for p in direction
        ]
        squared = [math.dist(v[model], v["observed"]) ** 2 for v in vectors]
        predicted_events = [p for p in matches if p[model]["mph"] >= EVENT_MPH]
        hit = sum(p["observed"]["mph"] >= EVENT_MPH for p in predicted_events)
        scores[model] = {
            "mae_mph": round(mae, 3) if matches else None,
            "bias_mph": round(fmean(errors), 3) if matches else None,
            "rmse_mph": round(math.sqrt(fmean(e * e for e in errors)), 3)
            if matches
            else None,
            "direction_mae_deg": round(fmean(angles), 2) if angles else None,
            "vector_rmse_mph": round(math.sqrt(fmean(squared)), 3) if squared else None,
            "delta_mae_mph": round(mae - control, 3) if matches else None,
            "hit": hit,
            "miss": observed_events - hit,
            "false_alarm": len(predicted_events) - hit,
        }
    excluded = [p for p in rows if p["status"] != "matched"]
    return {
        "n": len(matches),
        "n_direction": len(direction),
        "n_vector": len(vectors),
        "models": scores,
        "exclusions": dict(Counter(p["status"] for p in excluded)),
        "exclusion_reasons": dict(
            Counter(p["reason"] for p in excluded if p["reason"])
        ),
        "flags": dict(Counter(flag for p in rows for flag in p["flags"])),
    }


def _group(rows, per_lead):
    speed = {label: [] for label in SPEED_BINS}
    direction = {sector: [] for sector in SECTORS}
    clean = []
    for p in rows:
        if p["status"] != "matched":
            clean.append(p)
            continue
        # Sensitivity only. Short runs with zero gust and wind may be genuine
        # calm conditions. The main sample keeps them under BreckWx policy.
        if ZERO in p["flags"]:
            clean.append(dict(p, status="excluded", reason=ZERO))
        else:
            clean.append(p)
        mph, bearing = p["observed"]["mph"], p["observed"]["from_deg_true"]
        speed[SPEED_BINS[0 if mph < 15 else 1 if mph < EVENT_MPH else 2]].append(p)
        if mph >= sv.DIRECTION_MIN and bearing is not None:
            sector = SECTORS[int((bearing + 22.5) // 45) % 8]
            direction[sector].append(p)
    return {
        "overall": _score(rows),
        "clean": _score(clean),
        "by_lead": {
            str(i): _score([p for p in per_lead if p["lead"] == i])
            for i in sorted(set(range(1, 7)) | {p["lead"] for p in per_lead})
        },
        "by_speed": {k: _score(v) for k, v in speed.items()},
        "by_direction": {k: _score(v) for k, v in direction.items()},
    }


def evaluate(pairs, feeds, now):
    """Update pair observations in place and return aggregate and station scores.

    Negative delta_mae_mph means lower paired absolute error than the control.
    Direction groups use measured winds of at least 5 mph. Speed scores include
    calms. Direction and vector metrics each use their own common sample.
    """
    sv.require(now.utcoffset() is not None, "A zoned evaluation time is required")
    selected, per_lead = {}, {}
    for p in pairs:
        key, priority = _reconcile(p, feeds, now)
        for table, index in ((selected, key), (per_lead, (*key, p["lead"]))):
            if index not in table or priority < table[index][0]:
                table[index] = (priority, p)
    rows = [p for _, p in selected.values()]
    leads = [p for _, p in per_lead.values()]
    results = {"all": _group(rows, leads)}
    for sid in sv.STATIONS:
        results[sid] = _group(
            [p for p in rows if p["station"] == sid],
            [p for p in leads if p["station"] == sid],
        )
    return results
