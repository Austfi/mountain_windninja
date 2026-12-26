"""Frozen, station-only calibration of HRRR 80 m driven WindNinja mass output."""

from datetime import UTC, timedelta
from functools import lru_cache
import json
from pathlib import Path
from statistics import median

VERSION = "mass80-station-v1"
HOUR = timedelta(hours=1)
COEFFICIENTS = Path(__file__).with_name("mass80_coefficients.json")


@lru_cache(maxsize=1)
def coefficients():
    data = json.loads(COEFFICIENTS.read_bytes())
    if data["version"] != VERSION:
        raise ValueError("Unknown station calibration")
    return data["stations"]


def usable_hours(recent, issued):
    """Bucket timestamps mark the beginning of an hour. Reject duplicate inputs."""
    unique = {}
    for sample in recent:
        dt = sample["time"]
        if dt.minute or dt.second or dt.microsecond or dt.utcoffset() is None:
            raise ValueError("Expected timestamp for start of station hour")
        if not issued - 4 * HOUR <= dt <= issued - HOUR:
            continue
        if dt in unique:
            raise ValueError("Duplicate input hour")
        if not 0 <= sample["mph"] <= 231:
            raise ValueError("Invalid wind speed")
        unique[dt] = sample
    times = sorted(unique, reverse=True)[:3]
    if not times or issued - times[0] >= 3 * HOUR:
        return []
    return [unique[t] for t in times]


def sector_bias(site, direction):
    """Interpolate the two nearest sector centers across true north."""
    sectors = coefficients()[site]["offset_mph"]
    position = (direction % 360) / 45
    i = int(position)
    frac = position - i
    return sectors[i] * (1 - frac) + sectors[(i + 1) % 8] * frac


def turn(angle, obs, weight):
    """Constrain steering to recent, mutually consistent non-light bearings."""
    if len(obs) < 2 or any(r["mph"] < 5 or r["from_deg_true"] is None for r in obs[:2]):
        return angle
    a, b = (r["from_deg_true"] for r in obs[:2])
    spread = (b - a + 180) % 360 - 180
    delta = (a + spread / 2 - angle + 180) % 360 - 180
    if abs(spread) > 45 or abs(delta) > 90:
        return angle
    return round(angle + 0.5 * weight * delta, 1) % 360


def correct(site, raw, recent, valid, issued):
    if valid <= issued or issued.utcoffset() is None or site not in coefficients():
        raise ValueError("Need a future valid hour and a calibrated station")
    speed, angle = raw["mph"], raw["from_deg_true"]
    if not 0 <= speed < 280 or (angle is not None and not 0 <= angle < 360):
        raise ValueError("Invalid mass wind")
    obs = usable_hours(recent, issued)
    directional = angle is not None and speed >= 1
    if directional:
        speed += min(1, speed / 10) * sector_bias(site, angle)
    weight, timestamp = 0.0, None
    if obs:
        newest = obs[0]["time"]
        timestamp = newest.astimezone(UTC).isoformat().replace("+00:00", "Z")
        elapsed = (valid - newest - HOUR) / HOUR
        weight = 0.60 * 2 ** (-elapsed / 3)
        target = (obs[0]["mph"] + median(r["mph"] for r in obs)) / 2
        speed += weight * max(-20, min(20, target - speed))
        if site != "CABP6" and directional and min(raw["mph"], speed) >= 5:
            angle = turn(angle, obs, weight)
    return {
        "corrected": {
            "mph": round(max(0, min(279.99, speed)), 2),
            "from_deg_true": angle if speed >= 1 else None,
        },
        "mode": ("direction+recent" if directional else "recent")
        if obs
        else ("direction" if directional else "raw"),
        "obs_time": timestamp,
        "obs_weight": round(weight, 5),
        "obs_count": len(obs),
    }
