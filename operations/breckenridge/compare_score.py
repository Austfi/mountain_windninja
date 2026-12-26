"""Prospective comparison on the issue ledger's 30-day window.

The caller supplies a single UTC cutoff, a station_verify feed per site and
records for the original and expanded comparisons. No downloads or file writes happen here.
A score samples each station and valid hour once. Lead scores additionally
condition on the issued forecast's lead, so their counts need not sum to n.
"""

import math
from collections import Counter
from statistics import fmean

import station_verify as sv

MODELS = ("hrrr", "mass", "momentum", "hrrr80", "rrfs80", "nbm")
EXPERIMENTS = ("hrrr80_50", "hrrr_profile")
ALL_MODELS = (*MODELS, *EXPERIMENTS)
CONTROL = "mass"
EXPERIMENT_CONTROL = "hrrr80"
EVENT_MPH = 30
SECTORS = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")
SPEED_BINS = ("<15", "15–29", "30+")
ZERO = "speed_and_gust_zero"


def _snapshot(feed, now):
    """Check a whole snapshot once, including rows that can affect flatline QC."""
    meta, _, bad = feed
    if meta["status"] == "unavailable":
        return feed, None, None, "station_not_refreshed"
    fetched = sv.utc(meta["fetched_utc"])
    observed = sv.utc(meta["observed_utc"])
    # Ignore individual rows after the last report below. If such a row
    # helped form a flatline, even earlier hours may have been contaminated.
    if (
        observed > fetched
        or fetched > now
        or any(
            dt > observed and reason == "zero_speed_and_gust_24h"
            for dt, reason in bad.items()
        )
    ):
        return feed, None, None, "future_station_data"
    return feed, fetched, observed, None


def _observations(pair, snapshot, now, valid, models=MODELS):
    """Only a newer observation or QC decision for this hour can replace it."""
    feed, fetched, observed, failure = snapshot
    _, rows, bad = feed
    close = valid + sv.HOUR
    if close > now:
        return "pending", None, "unfinished_hour", []
    stamp = pair.get("observation_fetched_utc")
    previous = sv.utc(stamp) if stamp else None
    if not failure:
        if fetched < close:
            failure = "station_not_refreshed"
        elif previous and fetched < previous <= now:
            failure = "older_station_data"
        elif valid > observed or (valid not in rows and valid not in bad):
            # During final settlement the 31-day feed drops the first hours
            # of this 30-day trial. An absent bucket is not a retraction.
            failure = "no_station_bucket"

    if failure:
        # Reuse only this pair's exact closed-hour result. Preserve a QC
        # rejection too, so a stale snapshot cannot resurrect bad wind.
        if previous is None or close <= previous <= now:
            if pair.get("status") == "matched" and pair.get("observed"):
                sample = pair["observed"]
                if not sv.finite(sample["mph"], sv.MAX_OBS_MPH):
                    return "excluded", None, "speed_range", []
                flags = list(pair.get("flags", []))
                if "previously_matched" not in flags:
                    flags.append("previously_matched")
                return "matched", sample, "previously_matched", flags
            if previous and pair.get("status") in ("missing", "excluded"):
                return pair["status"], None, pair["reason"], list(pair.get("flags", []))
        if failure == "no_station_bucket":
            return "missing", None, "missing_speed", []
        return "unavailable", None, failure, []

    # A present bucket with an explicit missing speed or new QC failure is
    # authoritative, unlike a bucket that simply aged out of the feed.
    status, sample, reason = sv.reconcile(pair, feed, now)
    pair["observation_fetched_utc"] = sv.iso(fetched)
    flags = []
    if status == "matched":
        speed = sample["mph"]
        gust = rows[valid].get("wind_gust")
        if not sv.finite(gust, sv.MAX_OBS_MPH):
            flags.append("missing_or_invalid_gust")
        elif speed == gust == 0:
            flags.append(ZERO)
        elif gust < speed:
            flags.append("gust_below_speed")
        if reason:
            flags.append(reason)
        if any(pair[m]["mph"] > 0 and pair[m]["from_deg_true"] is None for m in models):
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


def _score(rows, models=MODELS, control=CONTROL):
    matches = [p for p in rows if p["status"] == "matched"]
    direction = [
        p
        for p in matches
        if p["observed"]["mph"] >= sv.DIRECTION_MIN
        and all(
            p[m]["mph"] > 0 and p[m]["from_deg_true"] is not None
            for m in (*models, "observed")
        )
    ]
    vectors = [{m: sv.vector(p[m]) for m in (*models, "observed")} for p in matches]
    vectors = [v for v in vectors if None not in v.values()]
    scores = {}
    control_mae = (
        fmean(abs(p[control]["mph"] - p["observed"]["mph"]) for p in matches)
        if matches
        else None
    )
    observed_events = sum(p["observed"]["mph"] >= EVENT_MPH for p in matches)
    for model in models:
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
            "delta_mae_mph": round(mae - control_mae, 3) if matches else None,
            "hit": hit,
            "miss": observed_events - hit,
            "false_alarm": len(predicted_events) - hit,
        }
    excluded = [p for p in rows if p["status"] != "matched"]
    flags = Counter(flag for p in rows for flag in p["flags"])
    # A missing experimental bearing reduces only the expanded sample.
    for p in matches:
        if "missing_model_direction" not in p["flags"] and any(
            p[m]["mph"] > 0 and p[m]["from_deg_true"] is None for m in models
        ):
            flags["missing_model_direction"] += 1
    return {
        "n": len(matches),
        "n_direction": len(direction),
        "n_vector": len(vectors),
        "models": scores,
        "exclusions": dict(Counter(p["status"] for p in excluded)),
        "exclusion_reasons": dict(
            Counter(p["reason"] for p in excluded if p["reason"])
        ),
        "flags": dict(flags),
    }


def _group(rows, per_lead, models, control):
    def score(subset):
        return _score(subset, models, control)

    joint = {s: {d: [] for d in SECTORS} for s in SPEED_BINS}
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
        band = SPEED_BINS[0 if mph < 15 else 1 if mph < EVENT_MPH else 2]
        speed[band].append(p)
        if mph >= sv.DIRECTION_MIN and bearing is not None:
            sector = SECTORS[int((bearing + 22.5) // 45) % 8]
            direction[sector].append(p)
            joint[band][sector].append(p)
    return {
        "overall": score(rows),
        "clean": score(clean),
        "by_lead": {
            str(i): score([p for p in per_lead if p["lead"] == i])
            for i in sorted(set(range(1, 7)) | {p["lead"] for p in per_lead})
        },
        "by_speed": {k: score(v) for k, v in speed.items()},
        "by_direction": {k: score(v) for k, v in direction.items()},
        "by_speed_direction": {
            band: {sector: score(v) for sector, v in by_sector.items()}
            for band, by_sector in joint.items()
        },
    }


def _cohort(selected, per_lead, models, control):
    rows = [p for _, p in selected.values()]
    leads = [p for _, p in per_lead.values()]
    result = {"all": _group(rows, leads, models, control)}
    for sid in sv.STATIONS:
        result[sid] = _group(
            [p for p in rows if p["station"] == sid],
            [p for p in leads if p["station"] == sid],
            models,
            control,
        )
    return result


def _consider(selected, per_lead, key, priority, p):
    for table, index in ((selected, key), (per_lead, (*key, p["lead"]))):
        if index not in table or priority < table[index][0]:
            table[index] = (priority, p)


def _expanded_priority(p, priority, valid, now):
    """A supplemental issue never inherits the earlier six-way release time."""
    if priority[0]:
        return None
    try:
        issued = priority[2]
        common = sv.utc(p.get("experimental_published_at") or p["published_at"])
        for m in EXPERIMENTS:
            sv.prediction(p[m])
            arm = sv.utc((p.get("arm_published_at") or {}).get(m, sv.iso(common)))
            if not issued <= arm <= common:
                return None
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    if common > now or common >= valid:
        return None
    return False, p["lead"], common


def evaluate(pairs, feeds, now):
    """Update pair observations in place and return aggregate and station scores.

    Negative delta_mae_mph means lower paired absolute error than the control.
    Direction groups use measured winds of at least 5 mph. Speed scores include
    calms. Direction and vector metrics each use their own common sample.
    """
    sv.require(now.utcoffset() is not None, "A zoned evaluation time is required")
    snapshots = {sid: _snapshot(feed, now) for sid, feed in feeds.items()}
    selected, per_lead, expanded, expanded_leads = {}, {}, {}, {}
    for p in pairs:
        key, priority = _reconcile(p, snapshots, now)
        _consider(selected, per_lead, key, priority, p)
        p["selected_experimental"] = False
        # A newer six-way issue can win the original comparison without
        # displacing a complete eight-way issue for that same station-hour.
        common = _expanded_priority(p, priority, key[1], now)
        if common is not None:
            _consider(expanded, expanded_leads, key, common, p)
    for _, p in expanded.values():
        p["selected_experimental"] = True
    result = _cohort(selected, per_lead, MODELS, CONTROL)
    result["experimental"] = _cohort(
        expanded, expanded_leads, ALL_MODELS, EXPERIMENT_CONTROL
    )
    return result
